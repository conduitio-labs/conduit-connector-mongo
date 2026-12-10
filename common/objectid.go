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

package common

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"

	"go.mongodb.org/mongo-driver/bson"
)

// MetadataObjectIDFields is the record metadata key under which the source lists
// the fields of a record whose values were ObjectIDs. The payload carries them as
// hex strings; this is how the destination tells them from strings that only look
// like one. The value is [ObjectIDFields] as JSON.
const MetadataObjectIDFields = "mongo.objectIdFields"

// ObjectIDFieldsVersion is the version of the [ObjectIDFields] format.
const ObjectIDFieldsVersion = 2

// objectIDHexLen is the length of an ObjectID in hex.
const objectIDHexLen = 24

// ObjectIDFields is the value of [MetadataObjectIDFields], format version 2:
//
//	{"v":2,"fields":[{"path":["_id"],"hex":"507f..."},{"path":["arr",0],"hex":"..."}]}
//
// A path is the keys from the root of the record to the value, as a JSON array: a
// document key is a string (any string, empty and dotted ones included), an array
// index is a number. Each field also carries the hex string the value had when the
// source read it, so the destination can tell that a processor renamed the field or
// changed its value, and refuse instead of converting something else. The paths of
// the key and of the payload share one list: the _id of a key and the _id of its
// document are one field.
type ObjectIDFields struct {
	Version int             `json:"v"`
	Fields  []ObjectIDField `json:"fields"`
}

// ObjectIDField is one ObjectID of a record.
type ObjectIDField struct {
	// Path is the keys (string) and array indexes (int) to the value.
	Path []any `json:"path"`
	// Hex is the value as the payload carries it.
	Hex string `json:"hex"`
}

// EncodeObjectIDFields returns the metadata value for the fields, in a stable order.
func EncodeObjectIDFields(fields []ObjectIDField) string {
	type keyed struct {
		key string
		f   ObjectIDField
	}

	ks := make([]keyed, 0, len(fields))
	for _, f := range fields {
		k, _ := json.Marshal(f.Path) //nolint:errchkjson // strings and ints only
		ks = append(ks, keyed{string(k), f})
	}
	sort.Slice(ks, func(i, j int) bool { return ks[i].key < ks[j].key })

	out := ObjectIDFields{Version: ObjectIDFieldsVersion, Fields: make([]ObjectIDField, 0, len(ks))}
	for _, k := range ks {
		out.Fields = append(out.Fields, k.f)
	}

	b, _ := json.Marshal(out) //nolint:errchkjson // strings and ints only

	return string(b)
}

// DecodeObjectIDFields parses the metadata value. It refuses a version it does not
// know, a malformed path and a value that is not a 24-character hex string, instead
// of guessing.
func DecodeObjectIDFields(value string) ([]ObjectIDField, error) {
	dec := json.NewDecoder(bytes.NewReader([]byte(value)))
	dec.UseNumber()
	dec.DisallowUnknownFields()

	var f ObjectIDFields
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("%s is not valid: %w", MetadataObjectIDFields, err)
	}
	if f.Version != ObjectIDFieldsVersion {
		return nil, fmt.Errorf("%s has version %d, this connector reads version %d",
			MetadataObjectIDFields, f.Version, ObjectIDFieldsVersion)
	}

	for i := range f.Fields {
		fd := &f.Fields[i]
		if len(fd.Path) == 0 {
			return nil, fmt.Errorf("%s has a field with an empty path", MetadataObjectIDFields)
		}
		for j, k := range fd.Path {
			switch x := k.(type) {
			case string:
			case json.Number:
				n, err := x.Int64()
				if err != nil || n < 0 {
					return nil, fmt.Errorf("%s: path %v has the index %s, want a non-negative integer",
						MetadataObjectIDFields, fd.Path, x)
				}
				fd.Path[j] = int(n)
			default:
				return nil, fmt.Errorf("%s: path %v has %v (%T), want a string or an index",
					MetadataObjectIDFields, fd.Path, k, k)
			}
		}
		if b, err := hex.DecodeString(fd.Hex); err != nil || len(fd.Hex) != objectIDHexLen || len(b) != 12 {
			return nil, fmt.Errorf("%s: path %v has the value %q, want 24 hex characters",
				MetadataObjectIDFields, fd.Path, fd.Hex)
		}
	}

	return f.Fields, nil
}

// ObjectIDFieldsOf returns every ObjectID in the document, arrays and nested
// documents included, appended to out.
func ObjectIDFieldsOf(doc bson.Raw, out []ObjectIDField) []ObjectIDField {
	return walkObjectIDs(doc, nil, false, out)
}

func walkObjectIDs(doc bson.Raw, prefix []any, isArray bool, out []ObjectIDField) []ObjectIDField {
	elems, err := doc.Elements()
	if err != nil {
		return out
	}

	for i, e := range elems {
		key := any(e.Key())
		if isArray {
			key = i
		}

		path := append(append([]any{}, prefix...), key)

		v := e.Value()
		switch v.Type { //nolint:exhaustive,nolintlint // the linter flags this only under some module paths
		case bson.TypeObjectID:
			out = append(out, ObjectIDField{Path: path, Hex: v.ObjectID().Hex()})
		case bson.TypeEmbeddedDocument:
			out = walkObjectIDs(v.Document(), path, false, out)
		case bson.TypeArray:
			out = walkObjectIDs(v.Array(), path, true, out)
		}
	}

	return out
}
