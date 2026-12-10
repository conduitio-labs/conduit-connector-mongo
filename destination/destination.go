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

//go:generate mockgen -destination mock/destination.go -package mock . Writer

package destination

import (
	"context"
	"fmt"
	"time"

	"github.com/conduitio-labs/conduit-connector-mongo/common"
	"github.com/conduitio-labs/conduit-connector-mongo/destination/writer"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsoncodec"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

// teardownTimeout bounds closing the connection pool.
const teardownTimeout = 10 * time.Second

// Writer defines a writer interface needed for the [Destination].
type Writer interface {
	Write(ctx context.Context, record opencdc.Record) error
}

// Destination Mongo Connector persists records to a MongoDB.
type Destination struct {
	sdk.UnimplementedDestination

	writer Writer
	client *mongo.Client
	config Config

	// poolMonitor, set by tests only, sees the connection pools the client opens
	// and closes.
	poolMonitor *event.PoolMonitor
	// commandMonitor, set by tests only, sees the commands the client sends.
	commandMonitor *event.CommandMonitor
}

func (d *Destination) Config() sdk.DestinationConfig {
	return &d.config
}

// NewDestination creates new instance of the Destination.
func NewDestination() sdk.Destination {
	return sdk.DestinationWithMiddleware(&Destination{})
}

// Open makes sure everything is prepared to receive records.
func (d *Destination) Open(ctx context.Context) error {
	// guard: update-mode-required tests=TestDestination_Open_RequiresUpdateMode
	// An update written in the wrong mode either deletes fields the record does
	// not carry (replace) or keeps fields the source dropped (merge). There is no
	// default that is safe for both kinds of source, so the choice is the user's.
	if d.config.UpdateMode == "" {
		return &writer.CodedError{
			Code: writer.CodeUpdateModeRequired,
			Msg:  "updateMode is not set",
			Fix: "set updateMode to \"replace\" if records carry whole documents (the MongoDB source's do), " +
				"which deletes the fields a record does not carry, or to \"merge\" if they carry only changed " +
				"fields, which keeps the others",
		}
	}

	// guard: object-id-coercion-required tests=TestDestination_Open_RequiresObjectIDCoercion
	// A record without mongo.objectIdFields does not say which of its strings are
	// ObjectIDs. Converting all of them rewrites strings that only look like one;
	// converting none breaks a pipeline that relied on it. The choice is the user's.
	if d.config.ObjectIDCoercion == "" {
		return &writer.CodedError{
			Code: writer.CodeObjectIDCoercionRequired,
			Msg:  "objectIdCoercion is not set",
			Fix: "set objectIdCoercion to \"hexStrings\" to convert every 24-character hex string in records " +
				"that do not list their ObjectID fields (what earlier versions did), or to \"none\" to keep them " +
				"strings; records from the MongoDB source list their ObjectID fields and ignore this setting",
		}
	}

	var err error
	opts := withMajorityWriteConcern(d.config.GetClientOptions()).SetRegistry(newBSONCodecRegistry())
	if d.poolMonitor != nil { // tests count the pools they leave open
		opts.SetPoolMonitor(d.poolMonitor)
	}
	if d.commandMonitor != nil { // tests see whether the sessions were ended
		opts.SetMonitor(d.commandMonitor)
	}

	d.client, err = mongo.Connect(ctx, opts)
	if err != nil {
		return fmt.Errorf("connect to mongo: %w", err)
	}

	if err = d.client.Ping(ctx, nil); err != nil {
		d.closeClient(ctx)

		return fmt.Errorf("ping to mongo: %w", err)
	}

	collection, err := common.GetMongoCollection(ctx, d.client, d.config.DB, d.config.Collection)
	if err != nil {
		d.closeClient(ctx)

		return fmt.Errorf("get mongo collection: %w", err)
	}

	d.writer = writer.NewWriter(collection, writer.WithUpdateMode(writer.UpdateMode(d.config.UpdateMode)),
		writer.WithObjectIDCoercion(writer.ObjectIDCoercion(d.config.ObjectIDCoercion)))

	return nil
}

// withMajorityWriteConcern makes writes wait for a majority of the replica set
// unless the connection string chose a write concern.
//
// Invariant 1: a record is acknowledged to Conduit only after the destination
// holds it durably. A write acknowledged by the primary alone (w=1) can be rolled
// back by a failover after Conduit has moved its position past it. The server's
// default is majority today, but an administrator can change it.
// guard: destination-write-concern tests=TestWithMajorityWriteConcern
func withMajorityWriteConcern(opts *options.ClientOptions) *options.ClientOptions {
	if opts.WriteConcern == nil {
		opts.SetWriteConcern(writeconcern.Majority())
	}

	return opts
}

// closeClient releases the connection pool of a failed Open. Teardown is not
// called for a connector that did not open.
func (d *Destination) closeClient(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), teardownTimeout)
	defer cancel()

	_ = d.client.Disconnect(ctx)
	d.client = nil
}

func newBSONCodecRegistry() *bsoncodec.Registry {
	registry := bson.NewRegistry()

	return registry
}

// Write writes a record into a Destination.
func (d *Destination) Write(ctx context.Context, records []opencdc.Record) (int, error) {
	for i, record := range records {
		if err := d.writer.Write(ctx, record); err != nil {
			return i, fmt.Errorf("write record: %w", err)
		}
	}

	return len(records), nil
}

// Teardown gracefully closes connections.
func (d *Destination) Teardown(ctx context.Context) error {
	// The context Conduit passes is cancelled when the pipeline stops. The driver
	// closes its connection pools whatever the context says, but with a cancelled
	// context it never sends endSessions, so the server keeps the sessions the
	// client used until they time out. Closing is bounded by a timeout of its own
	// instead.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), teardownTimeout)
	defer cancel()

	if d.client != nil {
		if err := d.client.Disconnect(ctx); err != nil {
			return fmt.Errorf("client disconnect: %w", err)
		}
	}

	return nil
}
