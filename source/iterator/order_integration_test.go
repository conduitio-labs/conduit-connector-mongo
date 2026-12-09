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

package iterator

import (
	"context"
	"os"
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// Changes to one document arrive in the order they were made (invariant 4): one
// change stream per collection, delivered in oplog order.
func TestCDC_OrderPerDocumentKey(t *testing.T) {
	t.Parallel()

	coll := orderCollection(t)

	c, err := newCDC(t.Context(), coll, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.stop(context.Background()) })

	const docs, updates = 5, 40
	for d := range docs {
		if _, err := coll.InsertOne(t.Context(), bson.M{"_id": d, "seq": 0}); err != nil {
			t.Fatal(err)
		}
	}
	for u := 1; u <= updates; u++ {
		for d := range docs {
			if _, err := coll.UpdateOne(t.Context(), bson.M{"_id": d}, bson.M{"$set": bson.M{"seq": u}}); err != nil {
				t.Fatal(err)
			}
		}
	}

	// The payload of an update is the document at lookup time, so it says nothing
	// about order. The resume token does: its data is the hex of the oplog time
	// followed by the position in it, so tokens of events in oplog order sort
	// ascending as strings.
	want := docs * (1 + updates)
	counts := map[any]int{}
	var prev string
	got := 0
	deadline := time.Now().Add(10 * time.Second)
	for got < want && time.Now().Before(deadline) {
		ok, err := c.hasNext(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			time.Sleep(10 * time.Millisecond)

			continue
		}
		rec, err := c.next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		counts[reflect.ValueOf(rec.Key).MapIndex(reflect.ValueOf("_id")).Interface()]++
		got++

		pos, err := parsePosition(rec.Position)
		if err != nil {
			t.Fatal(err)
		}
		data, err := pos.ResumeToken.LookupErr("_data")
		if err != nil {
			t.Fatal(err)
		}
		if cur := data.StringValue(); cur <= prev {
			t.Fatalf("event %d is out of order: token %s after %s", got, cur, prev)
		} else {
			prev = cur
		}
	}
	if got != want {
		t.Fatalf("want %d events, got %d", want, got)
	}
	for d, n := range counts {
		if n != 1+updates {
			t.Fatalf("document %v: want %d events, got %d", d, 1+updates, n)
		}
	}
}

// orderCollection returns an empty collection in a database of its own, or skips
// the test when no server is configured.
func orderCollection(t *testing.T) *mongo.Collection {
	t.Helper()

	uri := os.Getenv("CONNECTION_URI")
	if uri == "" {
		t.Skip("CONNECTION_URI is not set")
	}

	client, err := mongo.Connect(t.Context(), options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	db := client.Database("test_iterator_order")
	if err := db.Drop(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Drop(context.Background()) })
	if err := db.CreateCollection(t.Context(), "c"); err != nil {
		t.Fatal(err)
	}
	coll := db.Collection("c")

	return coll
}
