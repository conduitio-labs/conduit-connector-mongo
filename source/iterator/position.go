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

package iterator

import (
	"encoding/json"
	"fmt"

	"github.com/conduitio/conduit-commons/opencdc"
	"go.mongodb.org/mongo-driver/bson"
)

// positionMode defines the [position] mode.
type positionMode string

// The available position modes are listed below.
const (
	modeSnapshot positionMode = "snapshot"
	modeCDC      positionMode = "cdc"
)

// position is an iterator position.
// It consists of a resumeToken token that allows us to resume a Change Stream
// or restart a snapshot process from a particular position.
type position struct {
	Mode positionMode `json:"mode"`
	// ResumeToken is a Change Stream resume token
	// that allows resuming a Change Stream.
	// This value is used if the mode is CDC.
	ResumeToken bson.Raw `json:"resumeToken,omitempty"`
	// Version is the position format. Version 2 holds the snapshot cursor as typed
	// BSON values. A position without it is version 1, whose cursor was plain JSON;
	// see [upgradePosition].
	Version int `json:"version,omitempty"`
	// Cursor is where a snapshot stopped. This value is used if the mode is snapshot
	// (or polling).
	Cursor *cursorPosition `json:"cursor,omitempty"`

	// Version 1 fields. They are read, never written.

	// LegacyElement is the version 1 value of the last processed element.
	LegacyElement any `json:"element,omitempty"`
	// LegacyElementID is the version 1 _id of the last processed element.
	LegacyElementID any `json:"elementId,omitempty"`
	// LegacyMaxElement is the version 1 maximum of the ordering field at the start.
	LegacyMaxElement any `json:"maxElement,omitempty"`
}

// positionVersion is the position format this version writes.
const positionVersion = 2

// cursorPosition is where a snapshot stopped, as typed values.
type cursorPosition struct {
	// Element is the ordering field value of the last processed element.
	Element *typedValue `json:"element,omitempty"`
	// ElementID is the _id of the last processed element. With an ordering field
	// that is not unique it breaks ties, so a batch boundary inside a run of
	// equal values neither skips nor repeats documents.
	ElementID *typedValue `json:"elementId,omitempty"`
	// Max is the maximum of the ordering field at the start of the snapshot.
	Max *typedValue `json:"max,omitempty"`
}

// marshalSDKPosition marshals the underlying [position] into a [opencdc.Position] as JSON bytes.
func (p *position) marshalSDKPosition() (opencdc.Position, error) {
	out := *p
	out.Version = positionVersion

	bytes, err := json.Marshal(&out)
	if err != nil {
		return nil, fmt.Errorf("marshal position: %w", err)
	}

	return bytes, nil
}

// parsePosition converts an [opencdc.Position] into a [position].
func parsePosition(sdkPosition opencdc.Position) (*position, error) {
	if sdkPosition == nil {
		return nil, errNilSDKPosition
	}

	var pos position
	if err := json.Unmarshal(sdkPosition, &pos); err != nil {
		return nil, fmt.Errorf("unmarshal opencdc.Position into position: %w", err)
	}

	return &pos, nil
}
