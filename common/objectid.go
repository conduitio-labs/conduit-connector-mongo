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
	"fmt"
	"sort"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
)

// MetadataObjectIDFields is the record metadata key under which the source lists
// the fields of a record whose values were ObjectIDs. The payload carries them as
// hex strings; this is how the destination tells them from strings that only look
// like one. The value is [ObjectIDFields] as JSON.
const MetadataObjectIDFields = "mongo.objectIdFields"

// ObjectIDFieldsVersion is the version of the [ObjectIDFields] format.
const ObjectIDFieldsVersion = 1

// ObjectIDFields is the value of [MetadataObjectIDFields], format version 1.
//
// A path is the keys from the root of the record to the value, joined with dots.
// An array element is its index. A dot or a backslash inside a key is escaped
// with a backslash. The paths of the key and of the payload share one list: the
// _id of a key and the _id of its document are one path.
type ObjectIDFields struct {
	Version int      `json:"v"`
	Paths   []string `json:"paths"`
}

// EncodeObjectIDFields returns the metadata value for the paths.
func EncodeObjectIDFields(paths []string) string {
	sorted := append([]string{}, paths...)
	sort.Strings(sorted)

	//nolint:errchkjson // strings only
	out, _ := json.Marshal(ObjectIDFields{Version: ObjectIDFieldsVersion, Paths: sorted})

	return string(out)
}

// DecodeObjectIDFields parses the metadata value. It refuses a version it does not
// know and a malformed path instead of guessing.
func DecodeObjectIDFields(value string) ([]string, error) {
	var f ObjectIDFields
	if err := json.Unmarshal([]byte(value), &f); err != nil {
		return nil, fmt.Errorf("%s is not valid JSON: %w", MetadataObjectIDFields, err)
	}
	if f.Version != ObjectIDFieldsVersion {
		return nil, fmt.Errorf("%s has version %d, this connector reads version %d",
			MetadataObjectIDFields, f.Version, ObjectIDFieldsVersion)
	}
	for _, p := range f.Paths {
		if _, err := SplitPath(p); err != nil {
			return nil, err
		}
	}

	return f.Paths, nil
}

func escapeKey(k string) string {
	return strings.NewReplacer(`\`, `\\`, ".", `\.`).Replace(k)
}

// SplitPath splits a path into its keys.
func SplitPath(path string) ([]string, error) {
	var (
		out []string
		cur strings.Builder
	)

	esc := false
	for _, r := range path {
		switch {
		case esc:
			if r != '.' && r != '\\' {
				return nil, fmt.Errorf("path %q has the unknown escape \\%c", path, r)
			}
			cur.WriteRune(r)
			esc = false
		case r == '\\':
			esc = true
		case r == '.':
			out = append(out, cur.String())
			cur.Reset()
		default:
			cur.WriteRune(r)
		}
	}
	if esc {
		return nil, fmt.Errorf("path %q ends in a backslash", path)
	}

	out = append(out, cur.String())
	for _, k := range out {
		if k == "" {
			return nil, fmt.Errorf("path %q has an empty key", path)
		}
	}

	return out, nil
}

// ObjectIDPaths returns the paths of every ObjectID in the document, arrays and
// nested documents included, appended to out.
func ObjectIDPaths(doc bson.Raw, out []string) []string {
	return walkObjectIDs(doc, "", out)
}

func walkObjectIDs(doc bson.Raw, prefix string, out []string) []string {
	elems, err := doc.Elements()
	if err != nil {
		return out
	}

	for _, e := range elems {
		path := escapeKey(e.Key())
		if prefix != "" {
			path = prefix + "." + path
		}

		v := e.Value()
		switch v.Type {
		case bson.TypeObjectID:
			out = append(out, path)
		case bson.TypeEmbeddedDocument:
			out = walkObjectIDs(v.Document(), path, out)
		case bson.TypeArray:
			out = walkObjectIDs(v.Array(), path, out)
		}
	}

	return out
}

// Index returns the array index a path key stands for.
func Index(key string) (int, bool) {
	i, err := strconv.Atoi(key)

	return i, err == nil && i >= 0
}
