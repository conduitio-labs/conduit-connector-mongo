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
	"fmt"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mongo/destination/writer"
	"github.com/conduitio-labs/conduit-connector-mongo/source/iterator"
	"github.com/conduitio/conduit-commons/opencdc"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

// A string that is not an ObjectID but looks like one: 24 hex characters.
const lookalike = "507f1f77bcf86cd799439011"

func objectIDTestDoc() bson.D {
	return bson.D{
		{Key: "_id", Value: primitive.NewObjectID()},
		{Key: "ref", Value: primitive.NewObjectID()},
		{Key: "nested", Value: bson.D{
			{Key: "r", Value: primitive.NewObjectID()},
			{Key: "s", Value: lookalike},
		}},
		{Key: "arr", Value: bson.A{primitive.NewObjectID(), lookalike}},
		{Key: "hash", Value: "aaaaaaaaaaaaaaaaaaaaaaaa"},
		{Key: "n", Value: int32(1)},
	}
}

// insertRaw inserts a document as raw BSON, so the test client's registry cannot
// change what is a string and what is an ObjectID.
func insertRaw(t *testing.T, coll *mongo.Collection, doc bson.D) {
	t.Helper()

	b, err := bson.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coll.InsertOne(t.Context(), bson.Raw(b)); err != nil {
		t.Fatal(err)
	}
}

// wantTypes checks the BSON type of each path of the stored document.
func wantTypes(t *testing.T, coll *mongo.Collection, id primitive.ObjectID, want map[string]bsontype.Type) {
	t.Helper()

	var raw bson.Raw
	if err := coll.FindOne(t.Context(), bson.M{"_id": id}).Decode(&raw); err != nil {
		t.Fatalf("find %s: %v", id.Hex(), err)
	}
	for path, typ := range want {
		var keys []string
		cur := ""
		for _, r := range path + "." {
			if r == '.' {
				keys = append(keys, cur)
				cur = ""

				continue
			}
			cur += string(r)
		}
		v, err := raw.LookupErr(keys...)
		if err != nil {
			t.Errorf("%s: %v (document %s)", path, err, raw)

			continue
		}
		if v.Type != typ {
			t.Errorf("%s: want %s, got %s", path, typ, v.Type)
		}
	}
}

// MongoDB to MongoDB keeps ObjectIDs as ObjectIDs and strings as strings: the
// _id, a reference, a nested reference and an array element are ObjectIDs again,
// and the strings that look like ObjectIDs are not turned into them. The source
// lists the ObjectID fields in mongo.objectIdFields, so the destination's
// objectIdCoercion does not matter: both settings give the same result. Before, the
// destination converted every 24-character hex string.
func TestExternalState_MongoToMongoKeepsObjectIDs(t *testing.T) {
	t.Parallel()

	want := map[string]bsontype.Type{
		"_id": bson.TypeObjectID, "ref": bson.TypeObjectID, "nested.r": bson.TypeObjectID,
		"nested.s": bson.TypeString, "arr.0": bson.TypeObjectID, "arr.1": bson.TypeString,
		"hash": bson.TypeString, "n": bson.TypeInt64,
	}

	for _, mode := range []writer.ObjectIDCoercion{writer.ObjectIDNone, writer.ObjectIDHexStrings} {
		for _, via := range []string{"snapshot", "change stream"} {
			t.Run(fmt.Sprintf("%s, %s", via, mode), func(t *testing.T) {
				t.Parallel()

				client := connect(t)
				src := newCollection(t, client)
				dst := plainCollection(t, "dst")

				doc := objectIDTestDoc()
				id, _ := doc[0].Value.(primitive.ObjectID)

				var recs []opencdc.Record
				if via == "snapshot" {
					insertRaw(t, src, doc)
					it, err := iterator.NewCombined(t.Context(), iterator.CombinedParams{
						Collection: src, BatchSize: 10, Snapshot: true, OrderingField: "_id",
					})
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = it.Stop(t.Context()) })
					if recs, err = readAll(t, it, time.Second); err != nil {
						t.Fatal(err)
					}
				} else {
					it, err := openStream(t, src, nil)
					if err != nil {
						t.Fatal(err)
					}
					insertRaw(t, src, doc)
					if recs, err = readAll(t, it, time.Second); err != nil {
						t.Fatal(err)
					}
				}
				if len(recs) != 1 {
					t.Fatalf("want 1 record, got %d", len(recs))
				}

				w := writer.NewWriter(dst, writer.WithUpdateMode(writer.UpdateModeReplace), writer.WithObjectIDCoercion(mode))
				if err := w.Write(t.Context(), recs[0]); err != nil {
					t.Fatal(err)
				}

				wantTypes(t, dst, id, want)
			})
		}
	}
}

// The payload does not change for consumers that are not MongoDB: ObjectIDs are
// still hex strings, and the list is in the metadata.
func TestExternalState_PayloadKeepsHexStringsAndListsTheObjectIDs(t *testing.T) {
	t.Parallel()

	client := connect(t)
	coll := newCollection(t, client)
	it, err := openStream(t, coll, nil)
	if err != nil {
		t.Fatal(err)
	}
	insertRaw(t, coll, objectIDTestDoc())

	recs, err := readAll(t, it, time.Second)
	if err != nil || len(recs) != 1 {
		t.Fatalf("%d records, %v", len(recs), err)
	}

	after, _ := recs[0].Payload.After.(opencdc.StructuredData)
	if s, ok := after["ref"].(string); !ok || len(s) != 24 {
		t.Fatalf("an ObjectID must stay a hex string in the payload, got %#v", after["ref"])
	}

	raw := recs[0].Metadata["mongo.objectIdFields"]
	want := `{"v":1,"paths":["_id","arr.0","nested.r","ref"]}`
	if raw != want {
		t.Fatalf("mongo.objectIdFields: want %s, got %s", want, raw)
	}
}
