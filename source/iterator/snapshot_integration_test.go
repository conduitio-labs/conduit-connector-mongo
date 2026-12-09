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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mongo/codec"
	"github.com/conduitio/conduit-commons/opencdc"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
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

	return readSnapshotOpts(t, coll, field, batch, pos, limit, false)
}

func readSnapshotOpts(
	t *testing.T, coll *mongo.Collection, field string, batch int, pos opencdc.Position, limit int,
	acceptRounded bool,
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
		collection: coll, orderingField: field, batchSize: batch, position: position, acceptRounded: acceptRounded,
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
	old.Cursor.ElementID = nil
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

// rawDocs inserts documents as raw BSON, so the test client's registry (which
// turns a string that looks like an ObjectID into one) cannot change their types.
func rawDocs(t *testing.T, coll *mongo.Collection, docs []bson.D) {
	t.Helper()

	var in []any
	for _, d := range docs {
		b, err := bson.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		in = append(in, bson.Raw(b))
	}
	if _, err := coll.InsertMany(t.Context(), in); err != nil {
		t.Fatal(err)
	}
}

// resumeAll reads 15 documents, resumes from the last position, and checks that all
// 40 documents arrive, each once: the cursor must come back as it was written.
func resumeAll(t *testing.T, coll *mongo.Collection, field string, acceptRounded bool) {
	t.Helper()

	for _, batch := range []int{7, 100} {
		first, err := readSnapshotOpts(t, coll, field, batch, nil, 15, acceptRounded)
		if err != nil || len(first) != 15 {
			t.Fatalf("batch %d, fresh: %d records, %v", batch, len(first), err)
		}
		rest, err := readSnapshotOpts(t, coll, field, batch, first[len(first)-1].Position, 0, acceptRounded)
		if err != nil {
			t.Fatalf("batch %d, resume: %v", batch, err)
		}
		all := append(append([]opencdc.Record{}, first...), rest...)
		if seen := ids(all); len(seen) != 40 || len(all) != 40 {
			t.Fatalf("batch %d: want 40 distinct documents once each, got %d distinct in %d records",
				batch, len(seen), len(all))
		}
	}
}

// The cursor of a snapshot keeps its BSON type through a position. As plain JSON a
// date became a string, a Decimal128 an object, a real hex string an ObjectID and
// an int64 a double: after a resume the filter compared across types and skipped
// documents (10 of 40 for dates, 0 of 40 for a hex string _id on a fresh start).
func TestSnapshot_CursorTypesSurviveAPosition(t *testing.T) {
	t.Parallel()

	base := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	cases := map[string]func(i int) bson.D{
		"date": func(i int) bson.D {
			return bson.D{{Key: "k", Value: primitive.NewDateTimeFromTime(base.Add(time.Duration(i) * time.Minute))}}
		},
		"decimal128": func(i int) bson.D {
			d, _ := primitive.ParseDecimal128(fmt.Sprintf("%d.50", i))

			return bson.D{{Key: "k", Value: d}}
		},
		"timestamp": func(i int) bson.D {
			return bson.D{{Key: "k", Value: primitive.Timestamp{T: uint32(1000 + i), I: 1}}} //nolint:gosec // i is below 40
		},
		"string": func(i int) bson.D { return bson.D{{Key: "k", Value: fmt.Sprintf("s%03d", i)}} },
		"double": func(i int) bson.D { return bson.D{{Key: "k", Value: float64(i) + 0.25}} },
		"int32":  func(i int) bson.D { return bson.D{{Key: "k", Value: int32(i)}} }, //nolint:gosec // i is below 40
		"int64":  func(i int) bson.D { return bson.D{{Key: "k", Value: int64(i)}} },
	}
	for name, mk := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			coll := snapshotCollection(t)
			var docs []bson.D
			for i := range 40 {
				docs = append(docs, mk(i))
			}
			rawDocs(t, coll, docs)
			resumeAll(t, coll, "k", false)
		})
	}

	t.Run("a real 24-hex string _id", func(t *testing.T) {
		t.Parallel()

		coll := snapshotCollection(t)
		var docs []bson.D
		for i := range 40 {
			docs = append(docs, bson.D{{Key: "_id", Value: fmt.Sprintf("%024x", 0xabc000+i)}})
		}
		rawDocs(t, coll, docs)
		resumeAll(t, coll, "_id", false)
	})
}

// An int64 beyond 2^53 is rounded to a double on its way to the engine, so the
// source refuses it unless told to accept the rounding. The cursor itself stays
// exact either way.
func TestSnapshot_Int64BeyondDoubleRange(t *testing.T) {
	t.Parallel()

	setup := func(t *testing.T) *mongo.Collection {
		t.Helper()

		coll := snapshotCollection(t)
		var docs []bson.D
		for i := range 40 {
			docs = append(docs, bson.D{{Key: "k", Value: int64(1<<53) + int64(i) + 1}})
		}
		rawDocs(t, coll, docs)

		return coll
	}

	t.Run("refused by default", func(t *testing.T) {
		t.Parallel()

		_, err := readSnapshot(t, setup(t), "k", 7, nil, 0)

		var coded *CodedError
		if !errors.As(err, &coded) || coded.Code != CodeNumberNotRepresentable {
			t.Fatalf("want code %q, got %v", CodeNumberNotRepresentable, err)
		}
	})

	t.Run("accepted: the cursor is exact", func(t *testing.T) {
		t.Parallel()

		resumeAll(t, setup(t), "k", true)
	})
}

// NaN sorts below every number and cannot be paged over.
func TestSnapshot_NaNIsRefused(t *testing.T) {
	t.Parallel()

	for name, nan := range map[string]any{
		"double":     math.NaN(),
		"decimal128": primitive.NewDecimal128(decimal128NaNHigh, 0),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			coll := snapshotCollection(t)
			rawDocs(t, coll, []bson.D{{{Key: "k", Value: 1.5}}, {{Key: "k", Value: nan}}, {{Key: "k", Value: 3.5}}})

			_, err := readSnapshot(t, coll, "k", 10, nil, 0)

			var coded *CodedError
			if !errors.As(err, &coded) || coded.Code != CodeSnapshotOrderingField {
				t.Fatalf("want code %q, got %v", CodeSnapshotOrderingField, err)
			}
		})
	}
}

// A version 1 position holds its cursor as plain JSON. It is read back as the type
// the collection proves it had, or refused.
func TestPosition_V1Upgrade(t *testing.T) {
	t.Parallel()

	oid, oid2 := primitive.NewObjectID(), primitive.NewObjectID()
	hexStr := fmt.Sprintf("%024x", 0xdead00)

	tests := []struct {
		name    string
		docs    []bson.D
		field   string
		v1      string // the v1 position JSON
		want    int    // records delivered after the position, -1: refused
		wantErr string
	}{
		{
			name:  "ObjectID _id",
			docs:  []bson.D{{{Key: "_id", Value: oid}}, {{Key: "_id", Value: oid2}}},
			field: "_id",
			v1:    fmt.Sprintf(`{"mode":"snapshot","element":%q,"maxElement":%q}`, oid.Hex(), oid2.Hex()),
			want:  1,
		},
		{
			name: "string _id that looks like an ObjectID",
			docs: []bson.D{
				{{Key: "_id", Value: hexStr}}, {{Key: "_id", Value: hexStr + "1"}}, {{Key: "_id", Value: hexStr + "2"}},
			},
			field: "_id",
			v1:    fmt.Sprintf(`{"mode":"snapshot","element":%q,"maxElement":%q}`, hexStr, hexStr+"2"),
			want:  2,
		},
		{
			name: "date",
			docs: []bson.D{
				{{Key: "k", Value: primitive.NewDateTimeFromTime(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))}},
				{{Key: "k", Value: primitive.NewDateTimeFromTime(time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC))}},
			},
			field: "k",
			v1:    `{"mode":"snapshot","element":"2024-01-01T00:00:00Z","maxElement":"2024-01-02T00:00:00Z"}`,
			want:  2, // no _id to break ties in a v1 cursor: the document it stopped on is read again
		},
		{
			name:    "the document the cursor names is gone",
			docs:    []bson.D{{{Key: "_id", Value: "present"}}},
			field:   "_id",
			v1:      `{"mode":"snapshot","element":"deleted","maxElement":"present"}`,
			want:    -1,
			wantErr: CodePositionAmbiguous,
		},
		{
			name:    "a number rounded by the old version",
			docs:    []bson.D{{{Key: "k", Value: int64(1<<53) + 1}}},
			field:   "k",
			v1:      `{"mode":"snapshot","element":9007199254740992,"maxElement":9007199254740992}`,
			want:    -1,
			wantErr: CodePositionAmbiguous,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			coll := snapshotCollection(t)
			rawDocs(t, coll, tt.docs)

			pos, err := parsePosition(opencdc.Position(tt.v1))
			if err == nil {
				err = upgradePosition(t.Context(), coll, tt.field, pos)
			}
			if tt.wantErr != "" {
				var coded *CodedError
				if !errors.As(err, &coded) || coded.Code != tt.wantErr {
					t.Fatalf("want code %q, got %v", tt.wantErr, err)
				}

				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if pos.Version != positionVersion || pos.LegacyElement != nil {
				t.Fatalf("the position was not upgraded: %+v", pos)
			}

			// what the upgraded position writes is read back as itself
			out, err := pos.marshalSDKPosition()
			if err != nil {
				t.Fatal(err)
			}
			again, err := parsePosition(out)
			if err != nil || again.Version != positionVersion || again.Cursor == nil || again.Cursor.Element == nil {
				t.Fatalf("v2 round trip: %+v %v", again, err)
			}

			recs, err := readSnapshot(t, coll, tt.field, 10, out, 0)
			if err != nil {
				t.Fatal(err)
			}
			if len(recs) != tt.want {
				t.Fatalf("want %d records after the position, got %d", tt.want, len(recs))
			}
		})
	}
}

// A version 1 position holds a number as a JSON number. After the upgrade the
// snapshot continues after it: the 15 documents read before the position and the 25
// read after it are all 40, each once. A source that reads the number as
// something else compares across types and loses most of the rest (30 of 40).
func TestPosition_V1NumericUpgradeResumes(t *testing.T) {
	t.Parallel()

	for _, field := range []string{"_id", "k"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()

			coll := snapshotCollection(t)
			var docs []bson.D
			for i := range 40 {
				id := int32(i) //nolint:gosec // i is below 40
				docs = append(docs, bson.D{{Key: "_id", Value: id}, {Key: "k", Value: float64(i) + 0.5}})
			}
			rawDocs(t, coll, docs)

			first, err := readSnapshot(t, coll, field, 7, nil, 15)
			if err != nil || len(first) != 15 {
				t.Fatalf("setup: %d records, %v", len(first), err)
			}

			// the position a version that wrote JSON would have left at that record
			last := first[len(first)-1]
			var element any = float64(14)
			if field == "k" {
				element = 14.5
			}
			v1 := map[string]any{"mode": "snapshot", "element": element, "maxElement": 39}
			if field == "k" {
				v1["elementId"] = 14
				v1["maxElement"] = 39.5
			}
			raw, err := json.Marshal(v1)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains(last.Position, []byte(`"version"`)) {
				t.Fatalf("setup: the position was not written as version 2: %s", last.Position)
			}

			pos, err := parsePosition(raw)
			if err != nil {
				t.Fatal(err)
			}
			if err := upgradePosition(t.Context(), coll, field, pos); err != nil {
				t.Fatal(err)
			}
			upgraded, err := pos.marshalSDKPosition()
			if err != nil {
				t.Fatal(err)
			}

			rest, err := readSnapshot(t, coll, field, 7, upgraded, 0)
			if err != nil {
				t.Fatal(err)
			}
			all := append(append([]opencdc.Record{}, first...), rest...)
			if seen := ids(all); len(seen) != 40 || len(all) != 40 {
				t.Fatalf("want 40 distinct documents once each, got %d distinct in %d records (%d after the position)",
					len(seen), len(all), len(rest))
			}
		})
	}
}
