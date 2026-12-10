// Copyright © 2026 Meroxa, Inc. & Yalantis
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package destination

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mongo/config"
	"github.com/conduitio/conduit-commons/opencdc"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// poolCounts counts the connection pools a client creates and closes. A pool the
// client does not close is a client nobody disconnected: its monitors and its
// connections run for the life of the process.
type poolCounts struct {
	created, closed         atomic.Int32
	connCreated, connClosed atomic.Int32
}

func (c *poolCounts) monitor() *event.PoolMonitor {
	return &event.PoolMonitor{Event: func(e *event.PoolEvent) {
		switch e.Type {
		case event.PoolCreated:
			c.created.Add(1)
		case event.PoolClosedEvent:
			c.closed.Add(1)
		case event.ConnectionCreated:
			c.connCreated.Add(1)
		case event.ConnectionClosed:
			c.connClosed.Add(1)
		}
	}}
}

// wantAllClosed waits until every pool that was created is closed, and fails if
// none was created (the test would then count nothing).
func (c *poolCounts) wantAllClosed(t *testing.T, what string) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if c.created.Load() > 0 && c.closed.Load() == c.created.Load() &&
			c.connClosed.Load() == c.connCreated.Load() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("%s: %d connection pools created, %d closed; %d connections created, %d closed", what,
		c.created.Load(), c.closed.Load(), c.connCreated.Load(), c.connClosed.Load())
}

// Open fails on Ping when the server cannot be reached. The client it created
// must not stay open: Conduit does not call Teardown for a connector that did not
// open. Needs no server; nothing listens on port 1.
func TestDestination_Open_PingFailureClosesTheClient(t *testing.T) {
	counts := &poolCounts{}

	d := &Destination{
		config: Config{
			UpdateMode: "replace", ObjectIDCoercion: "none",
			Config: config.Config{URIStr: "mongodb://127.0.0.1:1/?directConnection=true", DB: "d", Collection: "c"},
		},
		poolMonitor: counts.monitor(),
	}
	if err := d.config.Config.Validate(t.Context()); err != nil {
		t.Fatal(err)
	}

	if err := d.Open(t.Context()); err == nil {
		t.Fatal("Open of an unreachable server must fail")
	}

	counts.wantAllClosed(t, "after Open failed on Ping")
}

// Teardown is called with the context of a pipeline that is stopping, which is
// already cancelled. Closing the client with it must still close every pool.
func TestDestination_Teardown_ClosesEveryPoolWithACancelledContext(t *testing.T) {
	uri := os.Getenv("CONNECTION_URI")
	if uri == "" {
		t.Skip("CONNECTION_URI is not set")
	}

	counts := &poolCounts{}
	coll := fmt.Sprintf("c_%d", time.Now().UnixNano())

	// Disconnect also ends the server sessions the client used. With a cancelled
	// context the command is never sent, and the sessions stay on the server until
	// they time out; the pools close either way, so the command is what is counted.
	var endSessions atomic.Int32
	commands := &event.CommandMonitor{Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
		if e.CommandName == "endSessions" {
			endSessions.Add(1)
		}
	}}

	d := &Destination{
		config: Config{
			UpdateMode: "replace", ObjectIDCoercion: "none",
			Config: config.Config{URIStr: uri, DB: "test_destination_pools", Collection: coll},
		},
		poolMonitor:    counts.monitor(),
		commandMonitor: commands,
	}
	if err := d.config.Config.Validate(t.Context()); err != nil {
		t.Fatal(err)
	}

	client, err := mongo.Connect(t.Context(), options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = client.Database("test_destination_pools").Drop(context.WithoutCancel(t.Context()))
		_ = client.Disconnect(context.WithoutCancel(t.Context()))
	})
	if err := client.Database("test_destination_pools").CreateCollection(t.Context(), coll); err != nil {
		t.Fatal(err)
	}

	if err := d.Open(t.Context()); err != nil {
		t.Fatal(err)
	}

	// a write uses (and returns to the pool) an implicit session
	rec := opencdc.Record{
		Operation: opencdc.OperationCreate,
		Key:       opencdc.StructuredData{"_id": "k"},
		Payload:   opencdc.Change{After: opencdc.StructuredData{"_id": "k"}},
	}
	if _, err := d.Write(t.Context(), []opencdc.Record{rec}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if err := d.Teardown(ctx); err != nil {
		t.Fatal(err)
	}

	counts.wantAllClosed(t, "after Teardown with a cancelled context")

	if endSessions.Load() == 0 {
		t.Fatal("Teardown with a cancelled context did not end the server sessions")
	}
}
