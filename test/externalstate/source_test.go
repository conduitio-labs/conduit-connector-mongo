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

package externalstate

import (
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mongo/source/iterator"
	"github.com/conduitio/conduit-commons/opencdc"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// A replace is a change to a document. It used to be filtered out of the change
// stream: replaceOne and findOneAndReplace never reached the target.
func TestExternalState_ReplaceIsDelivered(t *testing.T) {
	t.Parallel()

	client := connect(t)
	coll := newCollection(t, client)
	it, err := openStream(t, coll, nil)
	if err != nil {
		t.Fatal(err)
	}

	id := primitive.NewObjectID()
	mustInsert(t, coll, bson.M{"_id": id, "a": 1, "b": 2})
	if _, err := coll.ReplaceOne(t.Context(), bson.M{"_id": id}, bson.M{"c": 9}); err != nil {
		t.Fatal(err)
	}

	recs, err := readAll(t, it, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("want insert and replace, got %d records", len(recs))
	}
	got := recs[1]
	if got.Operation != opencdc.OperationUpdate {
		t.Fatalf("replace: want an update record, got %s", got.Operation)
	}
	after, ok := got.Payload.After.(opencdc.StructuredData)
	if !ok || after["c"] != int32(9) || len(after) != 2 { // _id and c: the old fields are gone
		t.Fatalf("replace: want the new document {_id, c}, got %#v", got.Payload.After)
	}
}

// An update whose document is deleted before the lookup runs has no
// post-update document. The record says so instead of carrying an empty one.
func TestExternalState_UpdateOfDeletedDocument(t *testing.T) {
	t.Parallel()

	client := connect(t)
	coll := newCollection(t, client)
	it, err := openStream(t, coll, nil)
	if err != nil {
		t.Fatal(err)
	}

	id := primitive.NewObjectID()
	mustInsert(t, coll, bson.M{"_id": id, "a": 1})
	if _, err := coll.UpdateOne(t.Context(), bson.M{"_id": id}, bson.M{"$set": bson.M{"a": 2}}); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.DeleteOne(t.Context(), bson.M{"_id": id}); err != nil {
		t.Fatal(err)
	}

	recs, err := readAll(t, it, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 {
		t.Fatalf("want insert, update, delete, got %d records", len(recs))
	}
	upd := recs[1]
	if upd.Operation != opencdc.OperationUpdate || upd.Payload.After != nil {
		t.Fatalf("want an update with a nil After, got %s %#v", upd.Operation, upd.Payload.After)
	}
	if upd.Metadata[iterator.MetadataFullDocumentLookup] != iterator.FullDocumentLookupMissing {
		t.Fatalf("want metadata %s=%s, got %v", iterator.MetadataFullDocumentLookup,
			iterator.FullDocumentLookupMissing, upd.Metadata)
	}
	if recs[2].Operation != opencdc.OperationDelete {
		t.Fatalf("want a delete after it, got %s", recs[2].Operation)
	}
}

// Dropping or renaming the collection, or dropping its database, ends the
// stream. The source used to read nothing and report nothing for ever, and
// anything written after the collection was recreated was never delivered.
func TestExternalState_StreamEndsAreErrors(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		act  func(t *testing.T, c *clientColl)
	}{
		{"collection dropped", func(t *testing.T, c *clientColl) {
			t.Helper()
			if err := c.coll.Drop(t.Context()); err != nil {
				t.Fatal(err)
			}
		}},
		{"collection renamed", func(t *testing.T, c *clientColl) {
			t.Helper()
			ns := dbName(t) + "." + c.coll.Name()
			cmd := bson.D{
				{Key: "renameCollection", Value: ns},
				{Key: "to", Value: ns + "_renamed"},
				{Key: "dropTarget", Value: true},
			}
			if err := c.client.Database("admin").RunCommand(t.Context(), cmd).Err(); err != nil {
				t.Fatal(err)
			}
		}},
		{"database dropped", func(t *testing.T, c *clientColl) {
			t.Helper()
			if err := c.client.Database(dbName(t)).Drop(t.Context()); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client := connect(t)
			coll := newCollection(t, client)
			it, err := openStream(t, coll, nil)
			if err != nil {
				t.Fatal(err)
			}

			mustInsert(t, coll, bson.M{"a": 1})
			tc.act(t, &clientColl{client, coll})
			// what a user does next: recreate and write
			mustInsert(t, client.Database(dbName(t)).Collection(coll.Name()), bson.M{"after": 1})

			recs, err := readAll(t, it, 2*time.Second)
			wantCode(t, err, iterator.CodeStreamInvalidated)
			if len(recs) != 1 {
				t.Fatalf("the insert before the event must be delivered first, got %d records", len(recs))
			}
		})
	}
}

// A position from before a drop is no longer usable. Resuming from it used to
// replay the drop, find the cursor closed and read nothing, with no error.
func TestExternalState_ResumeAcrossDrop(t *testing.T) {
	t.Parallel()

	client := connect(t)
	coll := newCollection(t, client)
	it, err := openStream(t, coll, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustInsert(t, coll, bson.M{"a": 1})
	recs, err := readAll(t, it, time.Second)
	if err != nil || len(recs) != 1 {
		t.Fatalf("setup: %d records, %v", len(recs), err)
	}
	pos := recs[0].Position
	if err := it.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}

	if err := coll.Drop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := client.Database(dbName(t)).CreateCollection(t.Context(), coll.Name()); err != nil {
		t.Fatal(err)
	}
	coll = client.Database(dbName(t)).Collection(coll.Name())
	mustInsert(t, coll, bson.M{"gap": 1})

	it2, err := openStream(t, coll, pos)
	if err == nil {
		_, err = readAll(t, it2, 2*time.Second)
	}
	var coded *iterator.CodedError
	if !errAs(err, &coded) ||
		(coded.Code != iterator.CodeStreamInvalidated && coded.Code != iterator.CodeResumeTokenInvalid) {
		t.Fatalf("want %s or %s, got %v", iterator.CodeStreamInvalidated, iterator.CodeResumeTokenInvalid, err)
	}
}

// A resume token older than the oplog must stop the source with a code, not
// skip the changes in between. The oplog is shrunk to its minimum and rolled by
// writing past it.
//
//nolint:paralleltest // rolls the oplog of the whole server, so nothing else may run beside it
func TestExternalState_OplogRolledPastToken(t *testing.T) {
	client := connect(t)
	coll := newCollection(t, client)
	it, err := openStream(t, coll, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustInsert(t, coll, bson.M{"a": 1})
	recs, err := readAll(t, it, time.Second)
	if err != nil || len(recs) != 1 {
		t.Fatalf("setup: %d records, %v", len(recs), err)
	}
	pos := recs[0].Position
	if err := it.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}

	admin := client.Database("admin")
	resize := bson.D{{Key: "replSetResizeOplog", Value: 1}, {Key: "size", Value: float64(990)}}
	if err := admin.RunCommand(t.Context(), resize).Err(); err != nil {
		t.Fatalf("cannot shrink the oplog on this server: %v", err)
	}

	junk := client.Database(dbName(t)).Collection("junk")
	t.Cleanup(func() { _ = junk.Drop(t.Context()) })
	pad := make([]byte, 4<<20)
	for i := range pad {
		pad[i] = byte(i * 7)
	}

	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		for range 40 {
			mustInsert(t, junk, bson.M{"pad": pad})
		}
		if _, err := junk.DeleteMany(t.Context(), bson.M{}); err != nil {
			t.Fatal(err)
		}

		_, err := openStream(t, coll, pos)
		if err == nil {
			continue // the token is still inside the oplog; write more
		}
		wantCode(t, err, iterator.CodeResumeHistoryLost)

		return
	}
	t.Fatal("the oplog did not roll past the token within 3 minutes")
}

// An int64 beyond 2^53 is rounded to a double on its way to the engine
// (Conduit sends structured data as a protobuf Struct). The source refuses the
// document with a code instead of delivering a different number.
func TestExternalState_Int64BeyondDoubleRange(t *testing.T) {
	t.Parallel()

	client := connect(t)
	coll := newCollection(t, client)
	it, err := openStream(t, coll, nil)
	if err != nil {
		t.Fatal(err)
	}

	mustInsert(t, coll, bson.M{"n": int64(1<<53) + 1})

	_, err = readAll(t, it, time.Second)
	wantCode(t, err, iterator.CodeNumberNotRepresentable)
}
