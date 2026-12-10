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

// Package externalstate holds the tests for what can happen to MongoDB while
// the connector is not looking: a collection dropped, renamed or recreated, a
// database dropped, an oplog that rolled past the resume token. Each test runs
// against a real replica set and names the case it covers; the catalogue is in
// docs/certification-audit.md. They skip when CONNECTION_URI is not set.
package externalstate

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mongo/codec"
	"github.com/conduitio-labs/conduit-connector-mongo/source/iterator"
	"github.com/conduitio/conduit-commons/opencdc"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// dbName returns a database per test, so a test that drops its database cannot
// disturb the others and the tests can run in parallel.
func dbName(t *testing.T) string {
	t.Helper()

	name := strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
	if len(name) > 40 {
		name = name[len(name)-40:]
	}

	return "ext_" + name
}

// connect returns a client built the way the source builds its own, or skips
// the test when no server is configured.
func connect(t *testing.T) *mongo.Client {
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
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.WithoutCancel(t.Context())) })

	return client
}

// newCollection drops and recreates a collection named after the test.
func newCollection(t *testing.T, client *mongo.Client) *mongo.Collection {
	t.Helper()

	db := client.Database(dbName(t))
	if err := db.Drop(t.Context()); err != nil {
		t.Fatalf("drop database: %v", err)
	}
	if err := db.CreateCollection(t.Context(), "c"); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	t.Cleanup(func() { _ = db.Drop(context.WithoutCancel(t.Context())) })

	return db.Collection("c")
}

// openStream opens the combined iterator the way the source does.
func openStream(t *testing.T, coll *mongo.Collection, pos opencdc.Position) (*iterator.Combined, error) {
	t.Helper()

	it, err := iterator.NewCombined(t.Context(), iterator.CombinedParams{
		Collection:    coll,
		BatchSize:     100,
		Snapshot:      false,
		OrderingField: "_id",
		SDKPosition:   pos,
	})
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}
	t.Cleanup(func() { _ = it.Stop(context.WithoutCancel(t.Context())) })

	return it, nil
}

// readAll reads until the iterator has nothing more for quiet, or returns an
// error. It returns the records read so far in both cases.
func readAll(t *testing.T, it *iterator.Combined, quiet time.Duration) ([]opencdc.Record, error) {
	t.Helper()

	var out []opencdc.Record
	deadline := time.Now().Add(quiet)
	for time.Now().Before(deadline) {
		ok, err := it.HasNext(t.Context())
		if err != nil {
			return out, fmt.Errorf("has next: %w", err)
		}
		if !ok {
			time.Sleep(25 * time.Millisecond)

			continue
		}
		rec, err := it.Next(t.Context())
		if err != nil {
			return out, fmt.Errorf("next: %w", err)
		}
		out = append(out, rec)
		deadline = time.Now().Add(quiet)
	}

	return out, nil
}

// wantCode fails the test unless err carries the stable code.
func wantCode(t *testing.T, err error, code string) {
	t.Helper()

	var coded *iterator.CodedError
	if !errors.As(err, &coded) {
		t.Fatalf("want error with code %q, got %v", code, err)
	}
	if coded.Code != code {
		t.Fatalf("want code %q, got %q (%v)", code, coded.Code, err)
	}
}

type clientColl struct {
	client *mongo.Client
	coll   *mongo.Collection
}

func mustInsert(t *testing.T, coll *mongo.Collection, doc any) {
	t.Helper()

	if _, err := coll.InsertOne(t.Context(), doc); err != nil {
		t.Fatalf("insert: %v", err)
	}
}

func errAs(err error, target any) bool { return err != nil && errors.As(err, target) }

// plainCollection returns a collection of a client with the driver's default
// registry, the one the destination now uses: no string becomes an ObjectID unless
// the destination converts it itself.
func plainCollection(t *testing.T, name string) *mongo.Collection {
	t.Helper()

	client, err := mongo.Connect(t.Context(), options.Client().ApplyURI(os.Getenv("CONNECTION_URI")))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.WithoutCancel(t.Context())) })

	return client.Database(dbName(t)).Collection(name)
}
