// Copyright © 2023 Meroxa, Inc. & Yalantis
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

package source

import (
	"context"
	"errors"

	"github.com/conduitio-labs/conduit-connector-mongo/config"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// Config contains source-specific configurable values.
type Config struct {
	sdk.DefaultSourceMiddleware
	config.Config

	// BatchSize is the size of a document batch.
	BatchSize int `json:"batchSize" default:"1000" validate:"gt=0,lt=100000"`
	// Snapshot determines whether the connector will take a snapshot
	// of the entire collection before starting CDC mode.
	Snapshot bool `json:"snapshot" default:"true"`
	// OrderingField is the name of a field that is used for ordering
	// collection documents when capturing a snapshot. It must hold a value of
	// one type (numbers, strings, dates or ObjectIds) in every document, or the
	// source stops with `mongo.snapshot.ordering_field_unusable`. It does not
	// have to be unique: ties are broken by `_id`.
	OrderingField string `json:"orderingField" default:"_id"`
	// AcceptInt64RoundedToDouble lets documents that hold an int64 beyond 2^53
	// through. Conduit sends structured data as a protobuf Struct, whose numbers
	// are doubles, so such a value arrives rounded (9007199254740993 becomes
	// 9007199254740992). Without this setting the source stops with
	// `mongo.record.number_not_representable` on the first such document.
	AcceptInt64RoundedToDouble bool `json:"acceptInt64RoundedToDouble" default:"false"`
	// Polling configures the fallback for servers without change streams.
	Polling PollingConfig `json:"polling"`
}

// PollingConfig is the fallback for servers that do not support change streams.
type PollingConfig struct {
	// AcceptMissedUpdatesDeletesAndLateInserts lets the source poll for new
	// documents when the server does not support change streams (Azure CosmosDB
	// for MongoDB). Polling reads documents whose orderingField is greater than the
	// last one it saw, so it never delivers an update or a delete, and misses an
	// insert whose orderingField is not greater than the last one read (a late
	// insert). Without this setting the source stops with `mongo.cdc.unsupported`.
	AcceptMissedUpdatesDeletesAndLateInserts bool `json:"acceptMissedUpdatesDeletesAndLateInserts" default:"false"`
}

func (c *Config) Validate(ctx context.Context) error {
	var errs []error
	if err := c.Config.Validate(ctx); err != nil {
		errs = append(errs, err)
	}
	if err := c.DefaultSourceMiddleware.Validate(ctx); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}
