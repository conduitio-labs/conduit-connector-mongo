// Copyright © 2025 Meroxa, Inc. & Yalantis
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
	"context"
	"errors"
	"fmt"

	"github.com/conduitio-labs/conduit-connector-mongo/config"
	"github.com/conduitio-labs/conduit-connector-mongo/destination/writer"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// Config contains destination-specific configurable values.
type Config struct {
	sdk.DefaultDestinationMiddleware
	config.Config

	// UpdateMode is how an update record is applied, and it has no default: the
	// destination refuses to open until it is set. `replace` writes the record's
	// document over the stored one, so every field the record does not carry is
	// deleted. `merge` sets only the fields the record carries and keeps the
	// others. Either way the document is created if it is missing. Choose
	// `replace` when records carry whole documents (the MongoDB source's do) and
	// `merge` when they carry only the changed fields.
	UpdateMode string `json:"updateMode"`
	// ObjectIDCoercion is what the destination does with a hex string in a record
	// that does not list its ObjectID fields in `mongo.objectIdFields`, and it has no
	// default: the destination refuses to open until it is set. `hexStrings`
	// converts every 24-character hex string, in any field, to an ObjectID (what
	// earlier versions did to every record). `none` keeps every string a string.
	// Records from the MongoDB source list their ObjectID fields, and then only those
	// fields are converted whatever this says.
	ObjectIDCoercion string `json:"objectIdCoercion"`
}

func (c *Config) Validate(ctx context.Context) error {
	var errs []error
	if err := c.Config.Validate(ctx); err != nil {
		errs = append(errs, err)
	}
	if c.UpdateMode != "" && c.UpdateMode != string(writer.UpdateModeReplace) &&
		c.UpdateMode != string(writer.UpdateModeMerge) {
		errs = append(errs, fmt.Errorf("updateMode must be %q or %q, got %q",
			writer.UpdateModeReplace, writer.UpdateModeMerge, c.UpdateMode))
	}
	if c.ObjectIDCoercion != "" && c.ObjectIDCoercion != string(writer.ObjectIDHexStrings) &&
		c.ObjectIDCoercion != string(writer.ObjectIDNone) {
		errs = append(errs, fmt.Errorf("objectIdCoercion must be %q or %q, got %q",
			writer.ObjectIDHexStrings, writer.ObjectIDNone, c.ObjectIDCoercion))
	}
	if err := c.DefaultDestinationMiddleware.Validate(ctx); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}
