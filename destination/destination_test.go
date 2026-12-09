// Copyright © 2022 Meroxa, Inc. & Yalantis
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

package destination

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsonrw"

	"github.com/conduitio-labs/conduit-connector-mongo/destination/mock"
	"github.com/conduitio-labs/conduit-connector-mongo/destination/writer"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"go.uber.org/mock/gomock"
)

func TestDestination_Write_success(t *testing.T) {
	t.Parallel()

	is := is.New(t)

	ctrl := gomock.NewController(t)
	ctx := t.Context()

	it := mock.NewMockWriter(ctrl)
	it.EXPECT().Write(ctx, opencdc.Record{}).Return(nil)

	d := Destination{
		writer: it,
	}

	count, err := d.Write(ctx, []opencdc.Record{{}})
	is.NoErr(err)

	is.Equal(count, 1)
}

func TestDestination_Write_failInsertRecord(t *testing.T) {
	t.Parallel()

	is := is.New(t)

	ctrl := gomock.NewController(t)
	ctx := t.Context()

	it := mock.NewMockWriter(ctrl)
	it.EXPECT().Write(ctx, opencdc.Record{}).Return(errors.New("insert record: fail"))

	d := Destination{
		writer: it,
	}

	_, err := d.Write(ctx, []opencdc.Record{{}})
	is.True(err != nil)
	is.Equal(err.Error(), "write record: insert record: fail")
}

func TestDestination_Teardown_successWriterIsNil(t *testing.T) {
	t.Parallel()

	is := is.New(t)

	ctx := t.Context()

	d := Destination{
		writer: nil,
	}

	err := d.Teardown(ctx)
	is.NoErr(err)
}

// There is no default update mode: replace deletes fields a partial record does
// not carry, merge keeps fields a source dropped.
func TestDestination_Open_RequiresUpdateMode(t *testing.T) {
	t.Parallel()

	d := Destination{}

	err := d.Open(t.Context())

	var coded *writer.CodedError
	if !errors.As(err, &coded) || coded.Code != writer.CodeUpdateModeRequired {
		t.Fatalf("want code %q, got %v", writer.CodeUpdateModeRequired, err)
	}

	bad := Config{UpdateMode: "overwrite"}
	if err := bad.Validate(t.Context()); err == nil {
		t.Fatal("an unknown updateMode must be rejected")
	}
}

// A record without mongo.objectIdFields does not say which of its strings are
// ObjectIDs, and there is no default for what to do.
func TestDestination_Open_RequiresObjectIDCoercion(t *testing.T) {
	t.Parallel()

	d := Destination{config: Config{UpdateMode: "replace"}}

	err := d.Open(t.Context())

	var coded *writer.CodedError
	if !errors.As(err, &coded) || coded.Code != writer.CodeObjectIDCoercionRequired {
		t.Fatalf("want code %q, got %v", writer.CodeObjectIDCoercionRequired, err)
	}
	if !strings.Contains(err.Error(), "objectIdCoercion") {
		t.Fatalf("the error must name the setting, got %v", err)
	}

	bad := Config{ObjectIDCoercion: "all"}
	if err := bad.Validate(t.Context()); err == nil {
		t.Fatal("an unknown objectIdCoercion must be rejected")
	}
}

// The destination's registry must not turn a string into an ObjectID. The earlier
// version registered a codec that did it for every 24-character hex string, in any
// field, whatever the record said.
func TestNewBSONCodecRegistry_ConvertsNoString(t *testing.T) {
	t.Parallel()

	const hex = "507f1f77bcf86cd799439011"

	var buf bytes.Buffer

	vw, err := bsonrw.NewBSONValueWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := bson.NewEncoder(vw)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.SetRegistry(newBSONCodecRegistry()); err != nil {
		t.Fatal(err)
	}
	if err := enc.Encode(bson.M{"s": hex, "n": bson.M{"s": hex}, "a": []any{hex}}); err != nil {
		t.Fatal(err)
	}
	b := buf.Bytes()

	for _, path := range [][]string{{"s"}, {"n", "s"}, {"a", "0"}} {
		v, err := bson.Raw(b).LookupErr(path...)
		if err != nil || v.Type != bson.TypeString {
			t.Fatalf("%v: want a string, got %v %v", path, v.Type, err)
		}
	}
}
