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
	"encoding/json"
	"slices"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestObjectIDFieldsOf(t *testing.T) {
	t.Parallel()

	oid := primitive.NewObjectID()
	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: oid},
		{Key: "a.b", Value: oid}, // a dot inside a key
		{Key: "", Value: oid},    // an empty key
		{Key: "s", Value: oid.Hex()},
		{Key: "n", Value: bson.D{
			{Key: "r", Value: oid},
			{Key: "arr", Value: bson.A{oid, "x", bson.D{{Key: "z", Value: oid}}}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	got := ObjectIDFieldsOf(raw, nil)
	paths := make([]string, 0, len(got))
	for _, f := range got {
		if f.Hex != oid.Hex() {
			t.Fatalf("%v holds %s, want %s", f.Path, f.Hex, oid.Hex())
		}
		b, _ := json.Marshal(f.Path)
		paths = append(paths, string(b))
	}
	slices.Sort(paths)

	want := []string{`[""]`, `["_id"]`, `["a.b"]`, `["n","arr",0]`, `["n","arr",2,"z"]`, `["n","r"]`}
	if !slices.Equal(paths, want) {
		t.Fatalf("want %v, got %v", want, paths)
	}

	// what is encoded is decoded back, with indexes as ints
	back, err := DecodeObjectIDFields(EncodeObjectIDFields(got))
	if err != nil || len(back) != len(got) {
		t.Fatalf("round trip: %v %v", back, err)
	}
	for _, f := range back {
		for _, k := range f.Path {
			switch k.(type) {
			case string, int:
			default:
				t.Fatalf("%v: %T", f.Path, k)
			}
		}
	}
}

func TestDecodeObjectIDFields(t *testing.T) {
	t.Parallel()

	const h = "507f1f77bcf86cd799439011"

	for _, ok := range []string{
		`{"v":2,"fields":[]}`,
		`{"v":2,"fields":[{"path":[""],"hex":"` + h + `"}]}`,
		`{"v":2,"fields":[{"path":["a",0,"b"],"hex":"` + h + `"}]}`,
	} {
		if _, err := DecodeObjectIDFields(ok); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}

	for _, bad := range []string{
		``, `{`, `{"v":1,"paths":["a"]}`, `{"v":3,"fields":[]}`,
		`{"v":2,"fields":[{"path":[],"hex":"` + h + `"}]}`,
		`{"v":2,"fields":[{"path":[true],"hex":"` + h + `"}]}`,
		`{"v":2,"fields":[{"path":[1.5],"hex":"` + h + `"}]}`,
		`{"v":2,"fields":[{"path":[-1],"hex":"` + h + `"}]}`,
		`{"v":2,"fields":[{"path":["a"],"hex":"abc"}]}`,
		`{"v":2,"fields":[{"path":["a"],"hex":"` + h + `","x":1}]}`,
	} {
		if _, err := DecodeObjectIDFields(bad); err == nil {
			t.Errorf("%s must be refused", bad)
		}
	}
}
