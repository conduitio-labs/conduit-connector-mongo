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
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mongo/config"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// driverGoroutines counts the goroutines of the MongoDB driver's topology (the
// connection pool and the server monitors). A client that is not disconnected
// leaves them running for the life of the process.
func driverGoroutines() int {
	buf := make([]byte, 1<<22)
	buf = buf[:runtime.Stack(buf, true)]

	n := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "mongo-driver/x/mongo/driver/topology") {
			n++
		}
	}

	return n
}

func leakDestination(t *testing.T, collection string) (*Destination, *mongo.Client) {
	t.Helper()

	uri := os.Getenv("CONNECTION_URI")
	if uri == "" {
		t.Skip("CONNECTION_URI is not set")
	}

	d := &Destination{config: Config{
		UpdateMode: "replace", ObjectIDCoercion: "none",
		Config: config.Config{URIStr: uri, DB: "test_destination_leak", Collection: collection},
	}}
	if err := d.config.Config.Validate(t.Context()); err != nil {
		t.Fatal(err)
	}

	client, err := mongo.Connect(t.Context(), options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	// let the test's own client start all of its goroutines before anyone counts
	if err := client.Ping(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)

	return d, client
}

// A failed Open must close the client it opened: Conduit does not call Teardown
// for a connector that did not open.
func TestDestination_Open_FailureClosesTheClient(t *testing.T) {
	d, _ := leakDestination(t, fmt.Sprintf("does_not_exist_%d", time.Now().UnixNano()))

	before := driverGoroutines()

	if err := d.Open(t.Context()); err == nil {
		t.Fatal("Open of a missing collection must fail")
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if driverGoroutines() <= before {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("the connection pool was not closed: %d driver goroutines, %d before", driverGoroutines(), before)
}

// Teardown is called with the context of a pipeline that is stopping, which is
// already cancelled. The driver abandons the pool when the context it is closed
// with is cancelled.
func TestDestination_Teardown_ClosesThePoolWithACancelledContext(t *testing.T) {
	name := fmt.Sprintf("c_%d", time.Now().UnixNano())
	d, client := leakDestination(t, name)

	if err := client.Database("test_destination_leak").CreateCollection(t.Context(), name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Database("test_destination_leak").Drop(context.Background()) })

	if err := d.Open(t.Context()); err != nil {
		t.Fatal(err)
	}

	open := driverGoroutines()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if err := d.Teardown(ctx); err != nil {
		t.Fatal(err)
	}

	// a client's pool and monitors are several goroutines; the test's own client is still open
	const poolGoroutines = 3

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if driverGoroutines() <= open-poolGoroutines {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("Teardown with a cancelled context left the pool open: %d driver goroutines, %d before",
		driverGoroutines(), open)
}
