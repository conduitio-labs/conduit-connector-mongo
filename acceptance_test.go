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

package mongo

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/brianvoe/gofakeit"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	testEnvNameURI       = "CONNECTION_URI"
	testDB               = "test_acceptance"
	testCollectionPrefix = "test_acceptance_coll"
)

type driver struct {
	sdk.ConfigurableAcceptanceTestDriver
}

// GenerateRecord overrides the [sdk.ConfigurableAcceptanceTestDriver] GenerateRecord method.
// It generates a MongoDB-specific payload and a random bson.ObjectID key converted to a string.
func (d driver) GenerateRecord(t *testing.T, operation opencdc.Operation) opencdc.Record {
	t.Helper()

	id := primitive.NewObjectID().String()

	return opencdc.Record{
		Operation: operation,
		// acceptance suite v2 acknowledges by position: a position that repeats
		// is an ack that repeats
		Position: opencdc.Position(id),
		Key: opencdc.StructuredData{
			"_id": id,
		},
		Payload: opencdc.Change{
			After: opencdc.StructuredData{
				"_id":        id,
				"name":       gofakeit.Name(),
				"email":      gofakeit.Email(),
				"created_at": time.Now().Format(time.RFC3339),
				"float64":    gofakeit.Float64(),
				"map":        map[string]any{"key1": gofakeit.Name(), "key2": gofakeit.Float64()},
				"slice":      []any{gofakeit.Name(), gofakeit.Float64()},
			},
		},
	}
}

// GeneratePoisonRecord overrides the [sdk.ConfigurableAcceptanceTestDriver] method of
// the same name for the write count case (DST-12): a create with no document is a
// record the destination refuses every time, with mongo.destination.empty_payload.
func (d driver) GeneratePoisonRecord(t *testing.T, operation opencdc.Operation) opencdc.Record {
	t.Helper()

	rec := d.GenerateRecord(t, operation)
	rec.Payload.After = nil

	return rec
}

func TestAcceptance(t *testing.T) {
	uri := os.Getenv(testEnvNameURI)
	if uri == "" {
		t.Skipf("%s env var must be set", testEnvNameURI)
	}

	cfg := map[string]string{
		"uri":                                uri,
		"db":                                 testDB,
		"sdk.schema.extract.key.enabled":     "false",
		"sdk.schema.extract.payload.enabled": "false",
	}

	// the destination has no default update mode and refuses to open without one;
	// the source does not know the parameter. Both use the collection beforeTest picks.
	dstCfg := map[string]string{"updateMode": "replace", "objectIdCoercion": "hexStrings"}
	for k, v := range cfg {
		dstCfg[k] = v
	}
	before := beforeTest(cfg)

	sdk.AcceptanceTestV2(t, driver{
		sdk.ConfigurableAcceptanceTestDriver{
			Config: sdk.ConfigurableAcceptanceTestDriverConfig{
				Connector:         Connector,
				ReadAllFromSource: true,
				// Not claimed: OrdersByKey. The suite writes several records with one key
				// and expects each to be stored; this destination keeps one document per
				// key, so the case cannot apply. Order per key is covered by
				// TestWriter_OrderPerKey and TestCDC_OrderPerDocumentKey.
				Capabilities: sdk.AcceptanceCapabilities{
					Source: sdk.SourceCapabilities{
						ExactResume:     true,
						SchemaEvolution: sdk.SchemaEvolutionEvolve,
					},
					Destination: sdk.DestinationCapabilities{
						Idempotence:     sdk.IdempotenceYes,
						SchemaEvolution: sdk.SchemaEvolutionEvolve,
					},
				},
				SourceConfig:      cfg,
				DestinationConfig: dstCfg,
				BeforeTest: func(t *testing.T) {
					t.Helper()
					before(t)
					dstCfg["collection"] = cfg["collection"]
				},
				AfterTest: afterTest(cfg),
			},
		},
	})
}

// beforeTest set the config collection field to a unique name prefixed with the testCollectionPrefix.
func beforeTest(cfg map[string]string) func(*testing.T) {
	return func(t *testing.T) {
		t.Helper()

		is := is.New(t)

		// create a test mongo client
		mongoClient, err := createTestMongoClient(context.WithoutCancel(t.Context()), cfg["uri"])
		is.NoErr(err)
		defer func() {
			err = mongoClient.Disconnect(context.WithoutCancel(t.Context()))
			is.NoErr(err)
		}()

		cfg["collection"] = fmt.Sprintf("%s_%d", testCollectionPrefix, time.Now().UnixNano())

		// connect to the test database and create a collection
		testDatabase := mongoClient.Database(cfg["db"])
		is.NoErr(testDatabase.CreateCollection(context.WithoutCancel(t.Context()), cfg["collection"]))
	}
}

// afterTest connects to a MongoDB instance and drops a test collection.
func afterTest(cfg map[string]string) func(*testing.T) {
	return func(t *testing.T) {
		t.Helper()

		is := is.New(t)

		// create a test mongo client
		mongoClient, err := createTestMongoClient(context.WithoutCancel(t.Context()), cfg["uri"])
		is.NoErr(err)
		defer func() {
			err = mongoClient.Disconnect(context.WithoutCancel(t.Context()))
			is.NoErr(err)
		}()

		// connect to the test database and collection
		testDatabase := mongoClient.Database(cfg["db"])
		testCollection := testDatabase.Collection(cfg["collection"])

		// drop the test collection
		err = testCollection.Drop(context.WithoutCancel(t.Context()))
		is.NoErr(err)
	}
}

// createTestMongoClient connects to a MongoDB by a provided URI.
func createTestMongoClient(ctx context.Context, uri string) (*mongo.Client, error) {
	opts := options.Client().ApplyURI(uri)

	mongoClient, err := mongo.Connect(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("mongo connect: %w", err)
	}

	return mongoClient, nil
}
