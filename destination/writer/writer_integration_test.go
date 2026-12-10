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

package writer_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/conduitio-labs/conduit-connector-mongo/common"
	"github.com/conduitio-labs/conduit-connector-mongo/destination/writer"
	"github.com/conduitio/conduit-commons/opencdc"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// newWriter returns a writer over an empty collection of its own, or skips the
// test when no server is configured.
func newWriter(t *testing.T, opts ...writer.Option) (*writer.Writer, *mongo.Collection) {
	t.Helper()

	uri := os.Getenv("CONNECTION_URI")
	if uri == "" {
		t.Skip("CONNECTION_URI is not set")
	}

	// the destination's registry is the driver's default: it converts nothing itself
	client, err := mongo.Connect(t.Context(), options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.WithoutCancel(t.Context())) })

	sum := sha256.Sum256([]byte(t.Name()))
	db := client.Database("writer_" + hex.EncodeToString(sum[:8]))
	if err := db.Drop(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Drop(context.WithoutCancel(t.Context())) })

	coll := db.Collection("c")

	return writer.NewWriter(coll, opts...), coll
}

// fields is a document as a record carries it.
type fields = opencdc.StructuredData

func mustWrite(t *testing.T, w *writer.Writer, rec opencdc.Record) {
	t.Helper()

	if err := w.Write(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
}

func record(op opencdc.Operation, id any, after fields) opencdc.Record {
	rec := opencdc.Record{Operation: op, Key: fields{"_id": id}}
	if after != nil {
		rec.Payload.After = after
	}

	return rec
}

func find(t *testing.T, coll *mongo.Collection, id any) (bson.M, bool) {
	t.Helper()

	var doc bson.M
	err := coll.FindOne(t.Context(), bson.M{"_id": id}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, false
	}
	if err != nil {
		t.Fatal(err)
	}

	return doc, true
}

func count(t *testing.T, coll *mongo.Collection) int64 {
	t.Helper()

	n, err := coll.CountDocuments(t.Context(), bson.M{})
	if err != nil {
		t.Fatal(err)
	}

	return n
}

func wantCode(t *testing.T, err error, code string) {
	t.Helper()

	var coded *writer.CodedError
	if !errors.As(err, &coded) || coded.Code != code {
		t.Fatalf("want code %q, got %v", code, err)
	}
}

// A crash replays the records after the last acknowledged position. InsertOne
// answered E11000 and stopped the pipeline.
func TestWriter_RedeliveredCreateIsIdempotent(t *testing.T) {
	t.Parallel()

	w, coll := newWriter(t)
	id := primitive.NewObjectID().Hex()

	for range 3 {
		for _, op := range []opencdc.Operation{opencdc.OperationCreate, opencdc.OperationSnapshot} {
			if err := w.Write(t.Context(), record(op, id, fields{"_id": id, "a": "x"})); err != nil {
				t.Fatalf("delivery of a %s: %v", op, err)
			}
		}
	}
	if n := count(t, coll); n != 1 {
		t.Fatalf("want one document, got %d", n)
	}
}

// An update of a document the target does not hold used to match nothing and
// report success.
func TestWriter_UpdateOfMissingDocumentCreatesIt(t *testing.T) {
	t.Parallel()

	w, coll := newWriter(t, writer.WithObjectIDCoercion(writer.ObjectIDHexStrings))
	id := primitive.NewObjectID().Hex()

	mustWrite(t, w, record(opencdc.OperationUpdate, id, fields{"_id": id, "a": 1}))
	oid, _ := primitive.ObjectIDFromHex(id)
	doc, ok := find(t, coll, oid)
	if !ok || doc["a"] == nil {
		t.Fatalf("the update was lost: found=%v doc=%v", ok, doc)
	}
}

// $set never removed a field: the target kept what the source had dropped.
func TestWriter_UpdateRemovesFields(t *testing.T) {
	t.Parallel()

	w, coll := newWriter(t)

	mustWrite(t, w, record(opencdc.OperationCreate, "k", fields{"_id": "k", "a": 1, "gone": 2}))
	mustWrite(t, w, record(opencdc.OperationUpdate, "k", fields{"_id": "k", "a": 5}))

	doc, ok := find(t, coll, "k")
	if !ok {
		t.Fatal("document missing")
	}
	if _, has := doc["gone"]; has || doc["a"] == nil || len(doc) != 2 {
		t.Fatalf("want {_id, a}, got %v", doc)
	}
}

func TestWriter_DeleteOfMissingDocumentSucceeds(t *testing.T) {
	t.Parallel()

	w, _ := newWriter(t)

	mustWrite(t, w, record(opencdc.OperationDelete, "nothing", nil))
}

func TestWriter_UpdateWithoutDocument(t *testing.T) {
	t.Parallel()

	t.Run("source marked the lookup missing: skipped", func(t *testing.T) {
		t.Parallel()

		w, coll := newWriter(t)
		rec := record(opencdc.OperationUpdate, "k", nil)
		rec.Metadata = opencdc.Metadata{"mongo.fullDocumentLookup": "missing"}

		mustWrite(t, w, rec)
		if n := count(t, coll); n != 0 {
			t.Fatalf("a skipped update must write nothing, got %d documents", n)
		}
	})

	t.Run("any other empty update: refused with a code", func(t *testing.T) {
		t.Parallel()

		w, _ := newWriter(t)

		wantCode(t, w.Write(t.Context(), record(opencdc.OperationUpdate, "k", nil)), writer.CodeEmptyPayload)
	})

	t.Run("an empty document is a document", func(t *testing.T) {
		t.Parallel()

		w, coll := newWriter(t)
		mustWrite(t, w, record(opencdc.OperationUpdate, "k", fields{}))
		if _, ok := find(t, coll, "k"); !ok {
			t.Fatal("the document with no fields was not written")
		}
	})
}

func TestWriter_NoKey(t *testing.T) {
	t.Parallel()

	w, coll := newWriter(t)

	keyless := func(op opencdc.Operation, after fields) opencdc.Record {
		rec := opencdc.Record{Operation: op}
		if after != nil {
			rec.Payload.After = after
		}

		return rec
	}

	wantCode(t, w.Write(t.Context(), keyless(opencdc.OperationDelete, nil)), writer.CodeKeyMissing)
	wantCode(t, w.Write(t.Context(), keyless(opencdc.OperationUpdate, fields{"a": 1})), writer.CodeKeyMissing)
	if err := w.Write(t.Context(), keyless(opencdc.OperationUpdate, fields{"a": 1})); !errors.Is(err, writer.ErrEmptyKey) {
		t.Fatalf("errors.Is(err, ErrEmptyKey) must keep working, got %v", err)
	}

	// the key is the document's _id when the record carries none
	mustWrite(t, w, keyless(opencdc.OperationCreate, fields{"_id": "own", "a": 1}))
	if _, ok := find(t, coll, "own"); !ok {
		t.Fatal("create keyed by the document's own _id was not written")
	}
	// no key, no _id: the server assigns one
	mustWrite(t, w, keyless(opencdc.OperationCreate, fields{"a": 2}))
	if n := count(t, coll); n != 2 {
		t.Fatalf("want 2 documents, got %d", n)
	}
	wantCode(t, w.Write(t.Context(), keyless(opencdc.OperationCreate, nil)), writer.CodeEmptyPayload)
}

func TestWriter_UniqueIndexClashHasACode(t *testing.T) {
	t.Parallel()

	w, coll := newWriter(t)
	if _, err := coll.Indexes().CreateOne(t.Context(), mongo.IndexModel{
		Keys: bson.D{{Key: "email", Value: 1}}, Options: options.Index().SetUnique(true),
	}); err != nil {
		t.Fatal(err)
	}

	mustWrite(t, w, record(opencdc.OperationCreate, "a", fields{"_id": "a", "email": "x"}))
	err := w.Write(t.Context(), record(opencdc.OperationCreate, "b", fields{"_id": "b", "email": "x"}))
	wantCode(t, err, writer.CodeDuplicateKey)
}

// The merge mode is for sources that send partial documents: it keeps the fields
// the record does not carry, and still creates a missing document.
func TestWriter_MergeMode(t *testing.T) {
	t.Parallel()

	w, coll := newWriter(t, writer.WithUpdateMode(writer.UpdateModeMerge))

	mustWrite(t, w, record(opencdc.OperationCreate, "k", fields{"_id": "k", "a": 1, "keep": 2}))
	mustWrite(t, w, record(opencdc.OperationUpdate, "k", fields{"a": 5}))
	doc, ok := find(t, coll, "k")
	if !ok || doc["keep"] == nil || doc["a"] == nil || len(doc) != 3 {
		t.Fatalf("want {_id, a, keep}, got %v", doc)
	}

	// missing document: created
	mustWrite(t, w, record(opencdc.OperationUpdate, "new", fields{"b": 1}))
	if _, ok := find(t, coll, "new"); !ok {
		t.Fatal("the update of a missing document was lost")
	}

	// nothing to set: an existing document is left alone, a missing one is created
	mustWrite(t, w, record(opencdc.OperationUpdate, "k", fields{"_id": "k"}))
	mustWrite(t, w, record(opencdc.OperationUpdate, "empty", fields{}))
	if doc, _ := find(t, coll, "k"); len(doc) != 3 {
		t.Fatalf("an update with nothing to set changed the document: %v", doc)
	}
	if _, ok := find(t, coll, "empty"); !ok {
		t.Fatal("the update with nothing to set did not create the missing document")
	}
}

// Integers are stored exactly. json.Unmarshal turned every number into a float64,
// so 9007199254740993 was stored as 9007199254740992.
func TestWriter_Int64IsStoredExactly(t *testing.T) {
	t.Parallel()

	const big = int64(1<<53) + 1

	w, coll := newWriter(t)
	doc := fields{"_id": int64(7), "n": big, "nested": fields{"m": big}}
	mustWrite(t, w, record(opencdc.OperationCreate, int64(7), doc))

	var got bson.M
	if err := coll.FindOne(t.Context(), bson.M{"_id": int64(7)}).Decode(&got); err != nil {
		t.Fatalf("a numeric _id must be found as the integer it was: %v", err)
	}
	if got["n"] != big {
		t.Fatalf("want the int64 %d, got %v (%T)", big, got["n"], got["n"])
	}
	if nested, _ := got["nested"].(bson.M); nested["m"] != big {
		t.Fatalf("a nested number lost its digits: %v", got["nested"])
	}

	t.Run("an integer beyond int64 is refused", func(t *testing.T) {
		t.Parallel()

		w, _ := newWriter(t)
		rec := opencdc.Record{
			Operation: opencdc.OperationCreate,
			Key:       opencdc.StructuredData{"_id": "x"},
			Payload:   opencdc.Change{After: opencdc.RawData(`{"_id":"x","n":18446744073709551616}`)},
		}
		wantCode(t, w.Write(t.Context(), rec), writer.CodeNumberNotRepresentable)
	})

	t.Run("a double stays a double", func(t *testing.T) {
		t.Parallel()

		w, coll := newWriter(t)
		rec := opencdc.Record{
			Operation: opencdc.OperationCreate,
			Key:       opencdc.StructuredData{"_id": "d"},
			Payload:   opencdc.Change{After: opencdc.RawData(`{"_id":"d","x":0.1,"e":1e3}`)},
		}
		mustWrite(t, w, rec)
		var doc bson.M
		if err := coll.FindOne(t.Context(), bson.M{"_id": "d"}).Decode(&doc); err != nil {
			t.Fatal(err)
		}
		if doc["x"] != 0.1 || doc["e"] != float64(1000) {
			t.Fatalf("want doubles, got %v", doc)
		}
	})
}

func hexID() string { return primitive.NewObjectID().Hex() }

func typeAt(t *testing.T, coll *mongo.Collection, id any, key string) string {
	t.Helper()

	var raw bson.Raw
	if err := coll.FindOne(t.Context(), bson.M{"_id": id}).Decode(&raw); err != nil {
		t.Fatal(err)
	}
	v, err := raw.LookupErr(key)
	if err != nil {
		t.Fatal(err)
	}

	return v.Type.String()
}

// A record without mongo.objectIdFields does not say which strings are ObjectIDs;
// objectIdCoercion decides. Under none a hex string stays a string, under
// hexStrings it becomes an ObjectID (what every record got before).
func TestWriter_UnmarkedHexStringFollowsTheSetting(t *testing.T) {
	t.Parallel()

	id := hexID()
	oid, _ := primitive.ObjectIDFromHex(id)

	t.Run("none: stays a string", func(t *testing.T) {
		t.Parallel()

		w, coll := newWriter(t, writer.WithObjectIDCoercion(writer.ObjectIDNone))
		mustWrite(t, w, record(opencdc.OperationCreate, id, fields{"_id": id, "ref": id}))

		if got := typeAt(t, coll, id, "ref"); got != "string" {
			t.Fatalf("ref: want string, got %s", got)
		}
		if got := typeAt(t, coll, id, "_id"); got != "string" {
			t.Fatalf("_id: want string, got %s", got)
		}
	})

	t.Run("hexStrings: converted", func(t *testing.T) {
		t.Parallel()

		w, coll := newWriter(t, writer.WithObjectIDCoercion(writer.ObjectIDHexStrings))
		mustWrite(t, w, record(opencdc.OperationCreate, id, fields{"_id": id, "ref": id, "arr": []any{id}}))

		for _, k := range []string{"ref", "arr.0"} {
			var raw bson.Raw
			if err := coll.FindOne(t.Context(), bson.M{"_id": oid}).Decode(&raw); err != nil {
				t.Fatal(err)
			}
			v, err := raw.LookupErr(strings.Split(k, ".")...)
			if err != nil || v.Type != bson.TypeObjectID {
				t.Fatalf("%s: want an ObjectID, got %v %v", k, v.Type, err)
			}
		}
	})
}

func marked(rec opencdc.Record, value string) opencdc.Record {
	rec.Metadata = opencdc.Metadata{"mongo.objectIdFields": value}

	return rec
}

// meta builds mongo.objectIdFields the way the source does: each path with the hex
// value it held. A path element that is an int is an array index.
func meta(fs ...common.ObjectIDField) string { return common.EncodeObjectIDFields(fs) }

func oidField(hex string, path ...any) common.ObjectIDField {
	return common.ObjectIDField{Path: path, Hex: hex}
}

// With the list, only the listed fields are converted, under either setting.
func TestWriter_OnlyListedFieldsAreConverted(t *testing.T) {
	t.Parallel()

	id := hexID()
	ref := hexID()
	look := hexID() // a string that merely looks like an ObjectID

	for _, mode := range []writer.ObjectIDCoercion{writer.ObjectIDNone, writer.ObjectIDHexStrings} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()

			w, coll := newWriter(t, writer.WithObjectIDCoercion(mode))
			rec := marked(record(opencdc.OperationCreate, id, fields{
				"_id": id, "ref": ref, "other": look, "": ref, "a.b": ref,
				"n": fields{"r": ref, "s": look}, "a": []any{ref, look},
			}), meta(
				oidField(id, "_id"), oidField(ref, "ref"), oidField(ref, "n", "r"), oidField(ref, "a", 0),
				oidField(ref, ""), oidField(ref, "a.b"),
			))
			mustWrite(t, w, rec)

			oid, _ := primitive.ObjectIDFromHex(id)
			var raw bson.Raw
			if err := coll.FindOne(t.Context(), bson.M{"_id": oid}).Decode(&raw); err != nil {
				t.Fatal(err)
			}
			for _, tc := range []struct {
				path []string
				want bsontype.Type
			}{
				{[]string{"ref"}, bson.TypeObjectID},
				{[]string{"other"}, bson.TypeString},
				{[]string{"n", "r"}, bson.TypeObjectID},
				{[]string{"n", "s"}, bson.TypeString},
				{[]string{"a", "0"}, bson.TypeObjectID},
				{[]string{"a", "1"}, bson.TypeString},
				{[]string{""}, bson.TypeObjectID},
				{[]string{"a.b"}, bson.TypeObjectID},
			} {
				v, err := raw.LookupErr(tc.path...)
				if err != nil || v.Type != tc.want {
					t.Fatalf("%q: want %s, got %v %v", tc.path, tc.want, v.Type, err)
				}
			}
		})
	}
}

func TestWriter_ObjectIDFieldsMetadata(t *testing.T) {
	t.Parallel()

	id := hexID()
	ref := hexID()
	other := hexID()

	t.Run("a delete is found by its ObjectID key", func(t *testing.T) {
		t.Parallel()

		w, coll := newWriter(t)
		mustWrite(t, w, marked(record(opencdc.OperationCreate, id, fields{"_id": id}), meta(oidField(id, "_id"))))
		mustWrite(t, w, marked(record(opencdc.OperationDelete, id, nil), meta(oidField(id, "_id"))))
		if n := count(t, coll); n != 0 {
			t.Fatalf("the delete did not find the document: %d left", n)
		}
	})

	cases := map[string]struct {
		rec  opencdc.Record
		code string
	}{
		// a processor renamed the field: the listed path is gone. Before, it was skipped
		// and the ObjectID was written as a string.
		"a listed field was renamed": {
			marked(
				record(opencdc.OperationCreate, id, fields{"_id": id, "renamed": ref}),
				meta(oidField(id, "_id"), oidField(ref, "ref")),
			),
			writer.CodeObjectIDPathMissing,
		},
		// after the rename, another hex string sits under the old name: converting it
		// would be a guess, and the old value is no longer there.
		"another hex string under the old name": {
			marked(
				record(opencdc.OperationCreate, id, fields{"_id": id, "ref": other}),
				meta(oidField(id, "_id"), oidField(ref, "ref")),
			),
			writer.CodeObjectIDValueChanged,
		},
		"a nested path is gone": {
			marked(
				record(opencdc.OperationCreate, id, fields{"_id": id, "n": fields{}}),
				meta(oidField(id, "_id"), oidField(ref, "n", "r")),
			),
			writer.CodeObjectIDPathMissing,
		},
		"an array index is gone": {
			marked(
				record(opencdc.OperationCreate, id, fields{"_id": id, "a": []any{}}),
				meta(oidField(id, "_id"), oidField(ref, "a", 0)),
			),
			writer.CodeObjectIDPathMissing,
		},
		"the value is not a string": {
			marked(
				record(opencdc.OperationCreate, id, fields{"_id": id, "ref": 5}),
				meta(oidField(id, "_id"), oidField(ref, "ref")),
			),
			writer.CodeObjectIDValueChanged,
		},
		"not JSON": {
			marked(record(opencdc.OperationCreate, id, fields{"_id": id}),
				`paths: _id`),
			writer.CodeObjectIDMetadataInvalid,
		},
		"version 1 is not read": {
			marked(record(opencdc.OperationCreate, id, fields{"_id": id}),
				`{"v":1,"paths":["_id"]}`),
			writer.CodeObjectIDMetadataInvalid,
		},
		"an unknown version": {
			marked(record(opencdc.OperationCreate, id, fields{"_id": id}),
				`{"v":3,"fields":[]}`),
			writer.CodeObjectIDMetadataInvalid,
		},
		"an empty path": {
			marked(record(opencdc.OperationCreate, id, fields{"_id": id}), `{"v":2,"fields":[{"path":[],"hex":"`+id+`"}]}`),
			writer.CodeObjectIDMetadataInvalid,
		},
		"a negative index": {
			marked(record(opencdc.OperationCreate, id, fields{"_id": id}),
				`{"v":2,"fields":[{"path":["a",-1],"hex":"`+id+`"}]}`),
			writer.CodeObjectIDMetadataInvalid,
		},
		"a stored value that is not hex": {
			marked(record(opencdc.OperationCreate, id, fields{"_id": id}), `{"v":2,"fields":[{"path":["a"],"hex":"nope"}]}`),
			writer.CodeObjectIDMetadataInvalid,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w, coll := newWriter(t)

			wantCode(t, w.Write(t.Context(), tc.rec), tc.code)
			if n := count(t, coll); n != 0 {
				t.Fatalf("a refused record must write nothing, got %d documents", n)
			}
		})
	}

	t.Run("without the metadata the setting decides", func(t *testing.T) {
		t.Parallel()

		w, coll := newWriter(t, writer.WithObjectIDCoercion(writer.ObjectIDNone))
		mustWrite(t, w, record(opencdc.OperationCreate, "k", fields{"_id": "k", "ref": ref}))
		if got := typeAt(t, coll, "k", "ref"); got != "string" {
			t.Fatalf("want string, got %s", got)
		}
	})
}

// Records for one key are written in the order they arrive: the document the
// collection ends with is the last one written, through any mix of operations.
func TestWriter_OrderPerKey(t *testing.T) {
	t.Parallel()

	w, coll := newWriter(t)

	for i := range 200 {
		op := opencdc.OperationUpdate
		if i == 0 {
			op = opencdc.OperationCreate
		}
		mustWrite(t, w, record(op, "k", fields{"_id": "k", "seq": i}))
	}
	doc, ok := find(t, coll, "k")
	if !ok || doc["seq"] != int64(199) {
		t.Fatalf("want the last write (seq 199), got %v", doc)
	}

	mustWrite(t, w, record(opencdc.OperationDelete, "k", nil))
	mustWrite(t, w, record(opencdc.OperationCreate, "k", fields{"_id": "k", "seq": 1000}))
	if doc, ok := find(t, coll, "k"); !ok || doc["seq"] != int64(1000) {
		t.Fatalf("want the create after the delete, got %v %v", doc, ok)
	}
}
