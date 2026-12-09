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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mongo/codec"
	"github.com/conduitio/conduit-commons/opencdc"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// snapshotCollection returns an empty collection of its own in a database of its
// own, or skips the test when no server is configured.
func snapshotCollection(t *testing.T) *mongo.Collection {
	t.Helper()

	uri := os.Getenv("CONNECTION_URI")
	if uri == "" {
		t.Skip("CONNECTION_URI is not set")
	}

	registry := bson.NewRegistry()
	registry.RegisterTypeMapEntry(bson.TypeObjectID, reflect.TypeOf(""))
	registry.RegisterTypeMapEntry(bson.TypeArray, reflect.TypeOf([]any{}))
	registry.RegisterKindEncoder(reflect.String, codec.StringObjectIDCodec{})

	client, err := mongo.Connect(t.Context(), options.Client().ApplyURI(uri).SetRegistry(registry))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.WithoutCancel(t.Context())) })

	sum := sha256.Sum256([]byte(t.Name()))
	db := client.Database("snap_" + hex.EncodeToString(sum[:8]))
	if err := db.Drop(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Drop(context.WithoutCancel(t.Context())) })

	return db.Collection("c")
}

// readSnapshot reads up to limit records (0: all) from a snapshot iterator built
// on a fresh or resumed position, and returns them with the error that stopped it.
func readSnapshot(
	t *testing.T, coll *mongo.Collection, field string, batch int, pos opencdc.Position, limit int,
) ([]opencdc.Record, error) {
	t.Helper()

	var position *position
	if pos != nil {
		var err error
		if position, err = parsePosition(pos); err != nil {
			t.Fatal(err)
		}
	}

	it, err := newSnapshot(t.Context(), snapshotParams{
		collection: coll, orderingField: field, batchSize: batch, position: position,
	})
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = it.stop(context.WithoutCancel(t.Context())) })

	var out []opencdc.Record
	for limit == 0 || len(out) < limit {
		ok, err := it.hasNext(t.Context())
		if err != nil {
			return out, err
		}
		if !ok {
			break
		}
		rec, err := it.next(t.Context())
		if err != nil {
			return out, err
		}
		out = append(out, rec)
	}

	return out, nil
}

func ids(recs []opencdc.Record) map[string]int {
	out := map[string]int{}
	for _, r := range recs {
		out[string(r.Key.Bytes())]++
	}

	return out
}

func insertGroups(t *testing.T, coll *mongo.Collection, groups, perGroup int) int {
	t.Helper()

	var docs []any
	for i := range groups * perGroup {
		docs = append(docs, bson.M{"grp": i / perGroup, "i": i})
	}
	if _, err := coll.InsertMany(t.Context(), docs); err != nil {
		t.Fatal(err)
	}

	return len(docs)
}

// With an orderingField that is not unique, the page boundary used to skip every
// remaining document that shared the last value: 35 of 50 were delivered.
func TestSnapshot_DuplicateOrderingValues(t *testing.T) {
	t.Parallel()

	for _, batch := range []int{1, 7, 10, 11, 100} {
		t.Run(fmt.Sprintf("batch %d", batch), func(t *testing.T) {
			t.Parallel()

			coll := snapshotCollection(t)
			total := insertGroups(t, coll, 5, 10)

			recs, err := readSnapshot(t, coll, "grp", batch, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			seen := ids(recs)
			if len(seen) != total || len(recs) != total {
				t.Fatalf("want %d distinct documents, each once; got %d distinct in %d records",
					total, len(seen), len(recs))
			}
		})
	}
}

// A restart in the middle of a run of equal values resumes after the last
// delivered document, not before the run and not after it.
func TestSnapshot_ResumeInsideRunOfEqualValues(t *testing.T) {
	t.Parallel()

	coll := snapshotCollection(t)
	total := insertGroups(t, coll, 5, 10)

	first, err := readSnapshot(t, coll, "grp", 7, nil, 13) // stops inside group 1
	if err != nil || len(first) != 13 {
		t.Fatalf("setup: %d records, %v", len(first), err)
	}

	rest, err := readSnapshot(t, coll, "grp", 7, first[len(first)-1].Position, 0)
	if err != nil {
		t.Fatal(err)
	}

	seen := ids(append(first, rest...))
	if len(seen) != total {
		t.Fatalf("want %d distinct documents after the resume, got %d", total, len(seen))
	}
	if len(first)+len(rest) != total {
		t.Fatalf("a resume must not repeat documents: %d records for %d documents", len(first)+len(rest), total)
	}
}

// A position written before ElementID existed has no tie-breaker. Resuming from
// it may repeat documents that share the last value; it must not skip them.
func TestSnapshot_PositionWithoutElementID(t *testing.T) {
	t.Parallel()

	coll := snapshotCollection(t)
	total := insertGroups(t, coll, 5, 10)

	first, err := readSnapshot(t, coll, "grp", 7, nil, 13)
	if err != nil || len(first) != 13 {
		t.Fatalf("setup: %d records, %v", len(first), err)
	}

	old, err := parsePosition(first[len(first)-1].Position)
	if err != nil {
		t.Fatal(err)
	}
	old.ElementID = nil
	oldPos, err := old.marshalSDKPosition()
	if err != nil {
		t.Fatal(err)
	}

	rest, err := readSnapshot(t, coll, "grp", 7, oldPos, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(ids(append(first, rest...))); got != total {
		t.Fatalf("want %d distinct documents, got %d: an old position skipped documents", total, got)
	}
}

// Documents the snapshot cannot page over are refused at open, with a code. They
// used to be skipped without a trace.
func TestSnapshot_OrderingFieldUnusable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		docs []any
	}{
		{"missing in some documents", []any{bson.M{"k": 1}, bson.M{"k": 2}, bson.M{"other": 3}}},
		{"null in some documents", []any{bson.M{"k": 1}, bson.M{"k": nil}}},
		{"another type in some documents", []any{bson.M{"k": 1}, bson.M{"k": "two"}}},
		{"missing in all documents", []any{bson.M{"other": 1}, bson.M{"other": 2}}},
		{"an array", []any{bson.M{"k": bson.A{1, 2}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			coll := snapshotCollection(t)
			if _, err := coll.InsertMany(t.Context(), tt.docs); err != nil {
				t.Fatal(err)
			}

			recs, err := readSnapshot(t, coll, "k", 10, nil, 0)

			var coded *CodedError
			if !errors.As(err, &coded) || coded.Code != CodeSnapshotOrderingField {
				t.Fatalf("want code %q, got %v (%d records)", CodeSnapshotOrderingField, err, len(recs))
			}
		})
	}

	t.Run("document without the field arrives after open", func(t *testing.T) {
		t.Parallel()

		coll := snapshotCollection(t)
		if err := coll.Database().CreateCollection(t.Context(), coll.Name()); err != nil {
			t.Fatal(err)
		}

		// an empty collection passes the check at open
		it, err := newSnapshot(t.Context(), snapshotParams{collection: coll, orderingField: "k", batchSize: 10})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = it.stop(context.WithoutCancel(t.Context())) })

		if _, err := coll.InsertOne(t.Context(), bson.M{"other": 1}); err != nil {
			t.Fatal(err)
		}

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			ok, err := it.hasNext(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				continue
			}
			_, err = it.next(t.Context())
			var coded *CodedError
			if !errors.As(err, &coded) || coded.Code != CodeSnapshotOrderingField {
				t.Fatalf("want code %q, got %v", CodeSnapshotOrderingField, err)
			}

			return
		}
		t.Fatal("the document was never read")
	})
}

// The default ordering field is _id: nothing changes for it.
func TestSnapshot_DefaultOrderingIsUnchanged(t *testing.T) {
	t.Parallel()

	coll := snapshotCollection(t)
	total := insertGroups(t, coll, 3, 40)

	recs, err := readSnapshot(t, coll, "_id", 25, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(ids(recs)) != total || len(recs) != total {
		t.Fatalf("want %d documents once each, got %d records", total, len(recs))
	}
}
