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
	"slices"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestObjectIDPaths(t *testing.T) {
	t.Parallel()

	oid := primitive.NewObjectID()
	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: oid},
		{Key: "a.b", Value: oid}, // a dot inside a key
		{Key: `c\d`, Value: oid}, // a backslash inside a key
		{Key: "s", Value: oid.Hex()},
		{Key: "n", Value: bson.D{
			{Key: "r", Value: oid},
			{Key: "arr", Value: bson.A{oid, "x", bson.D{{Key: "z", Value: oid}}}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	got := ObjectIDPaths(raw, nil)
	want := []string{"_id", `a\.b`, `c\\d`, "n.r", "n.arr.0", "n.arr.2.z"}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("want %v, got %v", want, got)
	}

	// every path splits back into the keys it came from
	for _, p := range got {
		if _, err := SplitPath(p); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
	}
	if keys, _ := SplitPath(`a\.b`); !slices.Equal(keys, []string{"a.b"}) {
		t.Fatalf("an escaped dot is part of the key, got %v", keys)
	}
	if keys, _ := SplitPath(`c\\d`); !slices.Equal(keys, []string{`c\d`}) {
		t.Fatalf("an escaped backslash is part of the key, got %v", keys)
	}
}

func TestDecodeObjectIDFields(t *testing.T) {
	t.Parallel()

	paths, err := DecodeObjectIDFields(EncodeObjectIDFields([]string{"b", "a"}))
	if err != nil || !slices.Equal(paths, []string{"a", "b"}) {
		t.Fatalf("round trip: %v %v", paths, err)
	}

	bads := []string{
		``, `{`, `{"v":2,"paths":[]}`, `{"v":1,"paths":[""]}`, `{"v":1,"paths":["a."]}`, `{"v":1,"paths":["a\"]}`,
	}
	for _, bad := range bads {
		if _, err := DecodeObjectIDFields(bad); err == nil {
			t.Errorf("%q must be refused", bad)
		}
	}
}
