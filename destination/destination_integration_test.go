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

package destination_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/brianvoe/gofakeit"
	mongoConn "github.com/conduitio-labs/conduit-connector-mongo"
	"github.com/conduitio-labs/conduit-connector-mongo/common"
	"github.com/conduitio-labs/conduit-connector-mongo/destination"
	"github.com/conduitio-labs/conduit-connector-mongo/destination/writer"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	testEnvNameURI       = "CONNECTION_URI"
	testDB               = "test_destination"
	testCollectionPrefix = "test_coll"

	// next consts will be used for test models as field names.
	testIDFieldName    = "_id"
	testEmailFieldName = "email"
	testNameFieldName  = "name"
)

func TestDestination_Write_snapshotSuccess(t *testing.T) {
	is := is.New(t)

	underTest := destination.NewDestination()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	//nolint:forcetypeassert // we know it's *Config
	cfg := underTest.Config().(*destination.Config)
	prepareConfig(t, cfg)

	col, err := getTestCollection(ctx, cfg.URIStr, cfg.Collection)
	is.NoErr(err)

	t.Cleanup(func() {
		cleanupCtx := context.WithoutCancel(ctx)
		err = col.Drop(cleanupCtx)
		is.NoErr(err)

		err = underTest.Teardown(ctx)
		is.NoErr(err)
	})

	err = underTest.Open(ctx)
	is.NoErr(err)

	testItem := createTestItem(t)

	n, err := underTest.Write(ctx, []opencdc.Record{sdk.Util.Source.NewRecordSnapshot(
		nil, nil,
		// in insert keys are not used, so we can omit it
		nil,
		opencdc.StructuredData(testItem),
	)})
	is.NoErr(err)
	is.Equal(n, 1)

	compareTestPayload(ctx, t, is, col, testItem)

	_, err = col.DeleteMany(ctx, bson.M{})
	is.NoErr(err)
}

func TestDestination_Write_insertSuccess(t *testing.T) {
	is := is.New(t)

	underTest := destination.NewDestination()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	//nolint:forcetypeassert // we know it's *Config
	cfg := underTest.Config().(*destination.Config)
	prepareConfig(t, cfg)

	col, err := getTestCollection(ctx, cfg.URIStr, cfg.Collection)
	is.NoErr(err)

	t.Cleanup(func() {
		cleanupCtx := context.WithoutCancel(ctx)
		err = col.Drop(cleanupCtx)
		is.NoErr(err)

		err = underTest.Teardown(ctx)
		is.NoErr(err)
	})

	err = underTest.Open(ctx)
	is.NoErr(err)

	testItem := createTestItem(t)

	n, err := underTest.Write(ctx,
		[]opencdc.Record{sdk.Util.Source.NewRecordCreate(
			nil,
			nil,
			nil,
			opencdc.StructuredData(testItem))})
	is.NoErr(err)
	is.Equal(n, 1)

	compareTestPayload(ctx, t, is, col, testItem)

	_, err = col.DeleteMany(ctx, bson.M{})
	is.NoErr(err)
}

func TestDestination_Write_updateSuccess(t *testing.T) {
	is := is.New(t)

	underTest := destination.NewDestination()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	//nolint:forcetypeassert // we know it's *Config
	cfg := underTest.Config().(*destination.Config)
	prepareConfig(t, cfg)
	// the update below carries only the changed field
	cfg.UpdateMode = "merge"

	col, err := getTestCollection(ctx, cfg.URIStr, cfg.Collection)
	is.NoErr(err)

	t.Cleanup(func() {
		cleanupCtx := context.WithoutCancel(ctx)
		err = col.Drop(cleanupCtx)
		is.NoErr(err)

		err = underTest.Teardown(ctx)
		is.NoErr(err)
	})

	err = underTest.Open(ctx)
	is.NoErr(err)

	testItem := createTestItem(t)

	n, err := underTest.Write(ctx, []opencdc.Record{sdk.Util.Source.NewRecordCreate(
		nil,
		nil,
		nil,
		opencdc.StructuredData(testItem))})
	is.NoErr(err)
	is.Equal(n, 1)

	testItem[testNameFieldName] = gofakeit.LastName()
	n, err = underTest.Write(ctx, []opencdc.Record{sdk.Util.Source.NewRecordUpdate(
		nil, nil,
		opencdc.StructuredData{testIDFieldName: testItem[testIDFieldName]},
		opencdc.StructuredData{}, // in update we are not using this field, so we can omit it
		opencdc.StructuredData{testNameFieldName: testItem[testNameFieldName]},
	)})
	is.NoErr(err)
	is.Equal(n, 1)

	compareTestPayload(ctx, t, is, col, testItem)

	_, err = col.DeleteMany(ctx, bson.M{})
	is.NoErr(err)
}

func TestDestination_Write_updateFailureNoKeys(t *testing.T) {
	is := is.New(t)

	underTest := destination.NewDestination()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	//nolint:forcetypeassert // we know it's *Config
	cfg := underTest.Config().(*destination.Config)
	prepareConfig(t, cfg)

	col, err := getTestCollection(ctx, cfg.URIStr, cfg.Collection)
	is.NoErr(err)

	t.Cleanup(func() {
		cleanupCtx := context.WithoutCancel(ctx)
		err = col.Drop(cleanupCtx)
		is.NoErr(err)

		err = underTest.Teardown(ctx)
		is.NoErr(err)
	})

	err = underTest.Open(ctx)
	is.NoErr(err)

	testItem := createTestItem(t)

	n, err := underTest.Write(ctx, []opencdc.Record{sdk.Util.Source.NewRecordCreate(
		nil,
		nil,
		nil,
		opencdc.StructuredData(testItem))})
	is.NoErr(err)
	is.Equal(n, 1)

	_, err = underTest.Write(ctx, []opencdc.Record{sdk.Util.Source.NewRecordUpdate(
		nil, nil,
		opencdc.StructuredData{},
		opencdc.StructuredData{}, // in update we are not using this field, so we can omit it
		opencdc.StructuredData{testNameFieldName: gofakeit.LastName()},
	)})
	is.True(errors.Is(err, writer.ErrEmptyKey))

	_, err = col.DeleteMany(ctx, bson.M{})
	is.NoErr(err)
}

func TestDestination_Write_deleteSuccess(t *testing.T) {
	is := is.New(t)

	underTest := destination.NewDestination()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	//nolint:forcetypeassert // we know it's *Config
	cfg := underTest.Config().(*destination.Config)
	prepareConfig(t, cfg)

	col, err := getTestCollection(ctx, cfg.URIStr, cfg.Collection)
	is.NoErr(err)

	t.Cleanup(func() {
		cleanupCtx := context.WithoutCancel(ctx)
		err = col.Drop(cleanupCtx)
		is.NoErr(err)

		err = underTest.Teardown(ctx)
		is.NoErr(err)
	})

	err = underTest.Open(ctx)
	is.NoErr(err)

	testItem := createTestItem(t)

	n, err := underTest.Write(ctx, []opencdc.Record{sdk.Util.Source.NewRecordCreate(
		nil,
		nil,
		nil,
		opencdc.StructuredData(testItem))})
	is.NoErr(err)
	is.Equal(n, 1)

	n, err = underTest.Write(ctx, []opencdc.Record{sdk.Util.Source.NewRecordDelete(
		nil, nil,
		opencdc.StructuredData{testIDFieldName: testItem[testIDFieldName]}, nil,
	)})
	is.NoErr(err)
	is.Equal(n, 1)

	res, err := col.Find(ctx, bson.M{})
	is.NoErr(err)
	is.True(!res.Next(ctx))

	_, err = col.DeleteMany(ctx, bson.M{})
	is.NoErr(err)
}

func compareTestPayload(
	ctx context.Context,
	t *testing.T,
	is *is.I,
	col *mongo.Collection,
	testRecordPayload opencdc.StructuredData,
) {
	t.Helper()

	c, err := col.CountDocuments(ctx, bson.D{})
	is.NoErr(err)
	is.Equal(c, int64(1))

	res, err := col.Find(ctx, bson.M{})
	is.NoErr(err)
	is.True(res.TryNext(ctx))
	var result map[string]any
	err = res.Decode(&result)
	is.NoErr(err)

	is.Equal(opencdc.StructuredData(result), testRecordPayload)
}

func getTestCollection(ctx context.Context, uri, collection string) (*mongo.Collection, error) {
	conn, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		return nil, fmt.Errorf("connect to mongo: %w", err)
	}

	database := conn.Database(testDB)
	if err = database.CreateCollection(ctx, collection); err != nil {
		return nil, fmt.Errorf("create collection: %w", err)
	}

	return database.Collection(collection), nil
}

func createTestItem(t *testing.T) map[string]any {
	t.Helper()

	return map[string]any{
		// testIDFieldName is declared as string for testing codec
		testIDFieldName:    primitive.NewObjectIDFromTimestamp(time.Now()).String(),
		testEmailFieldName: gofakeit.Email(),
		testNameFieldName:  gofakeit.Name(),
	}
}

// prepareConfig prepares a config with the required fields.
func prepareConfig(t *testing.T, cfg *destination.Config) {
	t.Helper()

	uri := os.Getenv(testEnvNameURI)
	if uri == "" {
		t.Skipf("%s env var must be set", testEnvNameURI)
	}

	cfgMap := map[string]string{
		"uri":        uri,
		"db":         testDB,
		"collection": fmt.Sprintf("%s_%d", testCollectionPrefix, time.Now().UnixNano()),
	}

	err := sdk.Util.ParseConfig(t.Context(), cfgMap, cfg, mongoConn.Connector.NewSpecification().SourceParams)
	if err != nil {
		t.Logf("parse configuration error: %v", err)
	}

	err = cfg.Validate(t.Context())
	if err != nil {
		t.Logf("config validation error: %v", err)
	}

	cfg.UpdateMode = "replace"          // no default: the destination refuses to open without one
	cfg.ObjectIDCoercion = "hexStrings" // likewise; the tests write records without mongo.objectIdFields
}

// Through the whole destination (its client, its registry): with the setting none
// and the list present, a hex string that is not listed stays a string, and only
// the listed field becomes an ObjectID. Re-adding a codec that converts every hex
// string to the destination's registry fails this.
func TestDestination_Write_unlistedHexStringStaysAString(t *testing.T) {
	is := is.New(t)

	underTest := destination.NewDestination()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	//nolint:forcetypeassert // we know it's *Config
	cfg := underTest.Config().(*destination.Config)
	prepareConfig(t, cfg)
	cfg.ObjectIDCoercion = "none"

	col, err := getTestCollection(ctx, cfg.URIStr, cfg.Collection)
	is.NoErr(err)

	t.Cleanup(func() {
		cleanupCtx := context.WithoutCancel(ctx)
		is.NoErr(col.Drop(cleanupCtx))
		is.NoErr(underTest.Teardown(ctx))
	})

	is.NoErr(underTest.Open(ctx))

	id := primitive.NewObjectID()
	look := primitive.NewObjectID().Hex()
	list := common.EncodeObjectIDFields([]common.ObjectIDField{{Path: []any{"_id"}, Hex: id.Hex()}})

	for name, md := range map[string]opencdc.Metadata{
		"with the list": {common.MetadataObjectIDFields: list},
		"no list":       nil,
	} {
		rec := opencdc.Record{
			Operation: opencdc.OperationCreate,
			Metadata:  md,
			Key:       opencdc.StructuredData{"_id": id.Hex()},
			Payload:   opencdc.Change{After: opencdc.StructuredData{"_id": id.Hex(), "other": look}},
		}
		n, err := underTest.Write(ctx, []opencdc.Record{rec})
		is.NoErr(err)
		is.Equal(n, 1)

		var raw bson.Raw
		filter := bson.M{"_id": id}
		if md == nil {
			filter = bson.M{"_id": id.Hex()} // none: the _id stays a string too
		}
		is.NoErr(col.FindOne(ctx, filter).Decode(&raw))

		v, err := raw.LookupErr("other")
		is.NoErr(err)
		if v.Type != bson.TypeString {
			t.Fatalf("%s: the unlisted hex string became %s", name, v.Type)
		}
		_, err = col.DeleteMany(ctx, bson.M{})
		is.NoErr(err)
	}
}
