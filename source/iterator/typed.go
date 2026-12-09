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
	"encoding/hex"
	"fmt"
	"math"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// maxExactInt is the largest integer a double holds exactly. Conduit sends
// structured data between the plugin and the engine as a protobuf Struct, whose
// numbers are doubles.
const maxExactInt = 1 << 53

// objectIDHexLen is the length of an ObjectID in hex.
const objectIDHexLen = 24

// typedValue is a BSON value with its type, so a position can hold a cursor
// that compares exactly as it did when it was written: an ObjectID stays an
// ObjectID, a string that looks like one stays a string, an int64 keeps its
// digits, a date stays a date. Plain JSON kept none of that (position version 1).
type typedValue struct {
	Type byte   `json:"t"`
	Data []byte `json:"b"`
}

func newTyped(v bson.RawValue) *typedValue {
	return &typedValue{Type: byte(v.Type), Data: append([]byte(nil), v.Value...)}
}

func (t *typedValue) raw() bson.RawValue {
	return bson.RawValue{Type: bsontype.Type(t.Type), Value: t.Data}
}

// isNaN reports whether v is a NaN. A NaN is not equal to itself in a language
// that follows IEEE 754 and sorts below every number in MongoDB, so a cursor
// that stops on one cannot be trusted to continue after it.
func isNaN(v bson.RawValue) bool {
	if f, ok := v.DoubleOK(); ok {
		return math.IsNaN(f)
	}
	if d, ok := v.Decimal128OK(); ok {
		return d.IsNaN()
	}

	return false
}

// checkNumbers fails closed on a number that would change on its way to the
// engine: an int64 beyond 2^53 is rounded to a double by the protobuf Struct
// Conduit uses, silently. Invariant 6.
// guard: record-number-exact tests=TestSnapshot_Int64BeyondDoubleRange|TestExternalState_Int64BeyondDoubleRange
func checkNumbers(v any) error {
	switch x := v.(type) {
	case int64:
		if x > maxExactInt || x < -maxExactInt {
			return newCodedError(CodeNumberNotRepresentable,
				fmt.Sprintf("a document holds the int64 %d, which a double cannot hold exactly: Conduit would "+
					"deliver %v", x, float64(x)),
				"keep the value below 2^53, store it as a string, or set acceptInt64RoundedToDouble to true "+
					"to accept the rounding", nil)
		}
	case map[string]any:
		for _, e := range x {
			if err := checkNumbers(e); err != nil {
				return err
			}
		}
	case []any:
		for _, e := range x {
			if err := checkNumbers(e); err != nil {
				return err
			}
		}
	}

	return nil
}

// upgradePosition turns a version 1 position, whose cursor is plain JSON, into a
// typed one, or refuses.
//
// The JSON lost the BSON type. A string may be a string, an ObjectID in hex or a
// date; a number may be an int32, an int64 or a double. The type is recovered by
// asking the collection which candidate names the document the cursor stopped on.
// If no candidate or more than one does (the document was deleted, or both
// exist), the position is ambiguous and guessing would skip or repeat documents
// without a trace, so the source stops.
//
// Invariant 2: a position is read back as it was written, or refused.
// guard: position-v1-ambiguous tests=TestPosition_V1Upgrade
func upgradePosition(ctx context.Context, coll *mongo.Collection, field string, pos *position) error {
	if pos == nil || pos.Version >= positionVersion || (pos.LegacyElement == nil && pos.LegacyMaxElement == nil) {
		return nil
	}

	cur := &cursorPosition{}

	var err error
	if pos.LegacyElement != nil {
		if cur.Element, err = resolveLegacy(ctx, coll, field, pos.LegacyElement); err != nil {
			return err
		}
	}
	if pos.LegacyElementID != nil {
		if cur.ElementID, err = resolveLegacy(ctx, coll, idFieldName, pos.LegacyElementID); err != nil {
			return err
		}
	}
	if pos.LegacyMaxElement != nil {
		if cur.Max, err = resolveLegacy(ctx, coll, field, pos.LegacyMaxElement); err != nil {
			return err
		}
	}

	pos.Cursor, pos.Version = cur, positionVersion
	pos.LegacyElement, pos.LegacyElementID, pos.LegacyMaxElement = nil, nil, nil

	return nil
}

func resolveLegacy(ctx context.Context, coll *mongo.Collection, field string, v any) (*typedValue, error) {
	cands, exact, err := legacyCandidates(v)
	if err != nil {
		return nil, err
	}
	if exact {
		return newTyped(cands[0]), nil
	}

	var found []bson.RawValue
	for _, c := range cands {
		n, err := coll.CountDocuments(ctx, bson.M{field: c}, options.Count().SetLimit(1))
		if err != nil {
			return nil, fmt.Errorf("resolve the cursor of a version 1 position: %w", err)
		}
		if n > 0 {
			found = append(found, c)
		}
	}
	if len(found) != 1 {
		return nil, newCodedError(CodePositionAmbiguous,
			fmt.Sprintf("the position was written by a version that kept the cursor %v (field %q) as plain JSON, "+
				"which lost its BSON type, and %d of its %d possible types name a document that exists",
				v, field, len(found), len(cands)),
			"reset the pipeline position to read the collection again from a new snapshot", nil)
	}

	return newTyped(found[0]), nil
}

// legacyCandidates returns the BSON values a JSON value may have been. exact is
// true when there is one and it needs no check.
func legacyCandidates(v any) ([]bson.RawValue, bool, error) {
	one := func(x any) ([]bson.RawValue, bool, error) {
		t, b, err := bson.MarshalValue(x)
		if err != nil {
			return nil, false, fmt.Errorf("marshal %v: %w", x, err)
		}

		return []bson.RawValue{{Type: t, Value: b}}, true, nil
	}

	switch x := v.(type) {
	case bool:
		return one(x)

	case float64:
		if x >= maxExactInt || x <= -maxExactInt {
			return nil, false, newCodedError(CodePositionAmbiguous,
				fmt.Sprintf("the position holds the number %v, rounded to a double by the version that wrote it; "+
					"the value it stood for is unknown", x),
				"reset the pipeline position to read the collection again from a new snapshot", nil)
		}

		return one(x)

	case string:
		return stringCandidates(x), false, nil

	case map[string]any:
		if s, ok := x["$numberDecimal"].(string); ok {
			d, err := primitive.ParseDecimal128(s)
			if err == nil {
				return one(d)
			}
		}
		t, tok := x["T"].(float64)
		i, iok := x["I"].(float64)
		if tok && iok {
			return one(primitive.Timestamp{T: uint32(t), I: uint32(i)})
		}
	}

	return nil, false, newCodedError(CodePositionAmbiguous,
		fmt.Sprintf("the position holds a cursor %v of a type this version cannot recover", v),
		"reset the pipeline position to read the collection again from a new snapshot", nil)
}

// stringCandidates returns what a JSON string may have been: a string, an
// ObjectID in hex, or a date.
func stringCandidates(x string) []bson.RawValue {
	var cands []bson.RawValue
	add := func(y any) {
		if t, b, err := bson.MarshalValue(y); err == nil {
			cands = append(cands, bson.RawValue{Type: t, Value: b})
		}
	}
	add(x)
	if len(x) == objectIDHexLen {
		if _, err := hex.DecodeString(x); err == nil {
			if oid, err := primitive.ObjectIDFromHex(x); err == nil {
				add(oid)
			}
		}
	}
	if ts, err := time.Parse(time.RFC3339Nano, x); err == nil {
		add(primitive.NewDateTimeFromTime(ts))
	}

	return cands
}
