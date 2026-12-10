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

package source

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mongo/config"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.mongodb.org/mongo-driver/event"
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
func TestSource_Open_PingFailureClosesTheClient(t *testing.T) {
	counts := &poolCounts{}

	s := &Source{
		config: Config{
			Config: config.Config{
				URIStr: "mongodb://127.0.0.1:1/?directConnection=true", DB: "d", Collection: "c",
			},
			BatchSize:     100,
			OrderingField: "_id",
		},
		poolMonitor: counts.monitor(),
	}
	if err := s.config.Config.Validate(t.Context()); err != nil {
		t.Fatal(err)
	}

	if err := s.Open(t.Context(), nil); err == nil {
		t.Fatal("Open of an unreachable server must fail")
	}

	counts.wantAllClosed(t, "after Open failed on Ping")
}

// Teardown is called with the context of a pipeline that is stopping, which is
// already cancelled. The driver closes its connection pools whatever the context
// says, so pools are not what the fix protects. What a cancelled context loses is
// the commands that tell the server to let go: killCursors for the open change
// stream, and endSessions for the sessions the client used. Without them the
// server keeps the cursor until it times out and the sessions until they expire.
// Close also reports the cancelled context as an error, which Teardown returns.
func TestSource_Teardown_TellsTheServerToLetGoWithACancelledContext(t *testing.T) {
	uri := rawURI(t)

	var killCursors, endSessions atomic.Int32
	commands := &event.CommandMonitor{Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
		switch e.CommandName {
		case "killCursors":
			killCursors.Add(1)
		case "endSessions":
			endSessions.Add(1)
		}
	}}

	coll := fmt.Sprintf("c_%d", time.Now().UnixNano())
	s := &Source{
		config: Config{
			Config:        config.Config{URIStr: uri, DB: "test_source_pools", Collection: coll},
			BatchSize:     100,
			OrderingField: "_id",
		},
		commandMonitor: commands,
	}
	if err := s.config.Config.Validate(t.Context()); err != nil {
		t.Fatal(err)
	}

	createCollection(t, uri, "test_source_pools", coll)

	if err := s.Open(t.Context(), nil); err != nil {
		t.Fatal(err)
	}

	// the open change stream holds a server-side cursor; reading uses a session
	if _, err := s.Read(t.Context()); err != nil && !errors.Is(err, sdk.ErrBackoffRetry) {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := s.Teardown(ctx) // checked after the commands: they are what is being tested

	if killCursors.Load() == 0 {
		t.Fatal("Teardown with a cancelled context did not kill the change stream's cursor on the server")
	}
	if endSessions.Load() == 0 {
		t.Fatal("Teardown with a cancelled context did not end the server sessions")
	}
	if err != nil {
		t.Fatalf("Teardown with a cancelled context failed: %v", err)
	}
}
