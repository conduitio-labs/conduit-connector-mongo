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
	"math/rand"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mongo/config"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// rawURI returns the server to test against, or skips the test.
func rawURI(t *testing.T) string {
	t.Helper()

	uri := os.Getenv("CONNECTION_URI")
	if uri == "" {
		t.Skip("CONNECTION_URI is not set")
	}

	return uri
}

// openRawSource opens the Source struct itself, without the SDK middleware, on a
// new empty collection. The middleware would hide what these tests are about: it
// sleeps between idle reads and reads from a goroutine of its own.
func openRawSource(t *testing.T) (*Source, *mongo.Collection) {
	t.Helper()

	uri := rawURI(t)

	cfg := Config{
		Config: config.Config{
			URIStr:     uri,
			DB:         "test_source_raw",
			Collection: fmt.Sprintf("c_%d_%d", time.Now().UnixNano(), rand.Int63()), //nolint:gosec // a name, not a secret
		},
		BatchSize:     100,
		OrderingField: "_id",
	}
	if err := cfg.Config.Validate(t.Context()); err != nil {
		t.Fatal(err)
	}

	client, err := mongo.Connect(t.Context(), options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	coll := client.Database(cfg.DB).Collection(cfg.Collection)
	if err := client.Database(cfg.DB).CreateCollection(t.Context(), cfg.Collection); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = coll.Drop(context.Background()) })

	s := &Source{config: cfg}
	if err := s.Open(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Teardown(context.Background()) })

	return s, coll
}

// A Read whose deadline expires inside a call to the server must not end the
// stream. The driver keeps the first error of a change stream for ever, so the
// deadline of a short Read (the SDK batch delay, the acceptance suite's idle
// read) used to make every later Read return "timed out while checking out a
// connection from connection pool".
func TestSource_Read_CallerDeadlineDoesNotEndTheStream(t *testing.T) {
	t.Parallel()

	s, coll := openRawSource(t)

	// idle reads with deadlines from 1 ms to 160 ms: most expire while the server
	// holds the getMore (the change stream waits up to 100 ms for an event)
	for i := range 80 {
		readCtx, cancel := context.WithTimeout(t.Context(), time.Duration(1+i*2)*time.Millisecond)
		_, err := s.Read(readCtx)
		cancel()

		if err != nil && !errors.Is(err, sdk.ErrBackoffRetry) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("read %d: %v", i, err)
		}
	}

	// the stream is alive: a write now is delivered
	if _, err := coll.InsertOne(t.Context(), bson.M{"after": "the deadlines"}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		rec, err := s.Read(t.Context())
		if errors.Is(err, sdk.ErrBackoffRetry) {
			continue
		}
		if err != nil {
			t.Fatalf("the stream ended: %v", err)
		}
		if rec.Operation != opencdc.OperationCreate {
			t.Fatalf("want the create, got %s", rec.Operation)
		}

		return
	}
	t.Fatal("the insert was never delivered")
}

// The SDK reads from a goroutine of its own and does not wait for it before it
// calls Teardown. Closing a change stream while another goroutine reads it makes
// the driver panic.
func TestSource_Teardown_WhileReading(t *testing.T) {
	t.Parallel()

	s, coll := openRawSource(t)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := s.Read(context.Background()); errors.Is(err, errClosed) {
				return
			}
		}
	}()
	t.Cleanup(func() { close(stop); wg.Wait() })

	for i := range 50 {
		if _, err := coll.InsertOne(t.Context(), bson.M{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)

	if err := s.Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(t.Context()); !errors.Is(err, errClosed) {
		t.Fatalf("a Read after Teardown must say the source is closed, got %v", err)
	}
}

// createCollection creates the collection a source opens, and drops the database
// at the end of the test.
func createCollection(t *testing.T, uri, db, coll string) {
	t.Helper()

	client, err := mongo.Connect(t.Context(), options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = client.Database(db).Drop(context.WithoutCancel(t.Context()))
		_ = client.Disconnect(context.WithoutCancel(t.Context()))
	})

	if err := client.Database(db).CreateCollection(t.Context(), coll); err != nil {
		t.Fatal(err)
	}
}
