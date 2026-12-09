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

package iterator

import (
	"errors"
	"os"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestChangeStreamEvent_ToRecord(t *testing.T) {
	t.Parallel()

	key := map[string]any{"_id": "k"}
	doc := map[string]any{"_id": "k", "a": 1}

	tests := []struct {
		name     string
		event    changeStreamEvent
		wantOp   opencdc.Operation
		wantNil  bool // After is nil
		wantMeta string
		wantCode string
	}{
		{
			name:   "insert",
			event:  changeStreamEvent{OperationType: operationTypeInsert, DocumentKey: key, FullDocument: doc},
			wantOp: opencdc.OperationCreate,
		},
		{
			name:   "update",
			event:  changeStreamEvent{OperationType: operationTypeUpdate, DocumentKey: key, FullDocument: doc},
			wantOp: opencdc.OperationUpdate,
		},
		{
			name:     "update, document gone",
			event:    changeStreamEvent{OperationType: operationTypeUpdate, DocumentKey: key},
			wantOp:   opencdc.OperationUpdate,
			wantNil:  true,
			wantMeta: FullDocumentLookupMissing,
		},
		{
			name:   "replace",
			event:  changeStreamEvent{OperationType: operationTypeReplace, DocumentKey: key, FullDocument: doc},
			wantOp: opencdc.OperationUpdate,
		},
		{
			name:    "delete",
			event:   changeStreamEvent{OperationType: operationTypeDelete, DocumentKey: key},
			wantOp:  opencdc.OperationDelete,
			wantNil: true,
		},
		{name: "drop", event: changeStreamEvent{OperationType: operationTypeDrop}, wantCode: CodeStreamInvalidated},
		{name: "rename", event: changeStreamEvent{OperationType: operationTypeRename}, wantCode: CodeStreamInvalidated},
		{
			name:     "dropDatabase",
			event:    changeStreamEvent{OperationType: operationTypeDropDatabase},
			wantCode: CodeStreamInvalidated,
		},
		{
			name:     "invalidate",
			event:    changeStreamEvent{OperationType: operationTypeInvalidate},
			wantCode: CodeStreamInvalidated,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec, err := tt.event.toRecord(false)
			if tt.wantCode != "" {
				var coded *CodedError
				if !errors.As(err, &coded) || coded.Code != tt.wantCode {
					t.Fatalf("want code %q, got %v", tt.wantCode, err)
				}

				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if rec.Operation != tt.wantOp {
				t.Fatalf("want %s, got %s", tt.wantOp, rec.Operation)
			}
			if gotNil := rec.Payload.After == nil; gotNil != tt.wantNil {
				t.Fatalf("After nil: want %v, got %v (%#v)", tt.wantNil, gotNil, rec.Payload.After)
			}
			if got := rec.Metadata[MetadataFullDocumentLookup]; got != tt.wantMeta {
				t.Fatalf("metadata %s: want %q, got %q", MetadataFullDocumentLookup, tt.wantMeta, got)
			}
		})
	}
}

func TestChangeStreamMatchPipeline_ListsEveryHandledEvent(t *testing.T) {
	t.Parallel()

	match, _ := changeStreamMatchPipeline[0].Value.(bson.M)
	field, _ := match["operationType"].(bson.M)
	in, _ := field["$in"].([]string)
	have := map[string]bool{}
	for _, op := range in {
		have[op] = true
	}
	for _, op := range []string{
		operationTypeInsert, operationTypeUpdate, operationTypeReplace, operationTypeDelete,
		operationTypeDrop, operationTypeRename, operationTypeDropDatabase, operationTypeInvalidate,
	} {
		if !have[op] {
			t.Errorf("the change stream filter drops %q events", op)
		}
	}
}

func TestClassifyChangeStreamError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		code string // empty: unchanged
	}{
		{
			"history lost",
			mongo.CommandError{Code: serverCodeChangeStreamHistoryLost, Name: "ChangeStreamHistoryLost"},
			CodeResumeHistoryLost,
		},
		{"fatal error", mongo.CommandError{Code: serverCodeChangeStreamFatalError}, CodeResumeTokenInvalid},
		{"invalid token", mongo.CommandError{Code: serverCodeInvalidResumeToken}, CodeResumeTokenInvalid},
		{"other server error", mongo.CommandError{Code: 11000}, ""},
		{"not a server error", errors.New("boom"), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := classifyChangeStreamError(tt.err)
			var coded *CodedError
			switch {
			case tt.code == "" && errors.As(got, &coded):
				t.Fatalf("want the error unchanged, got code %q", coded.Code)
			case tt.code != "" && (!errors.As(got, &coded) || coded.Code != tt.code):
				t.Fatalf("want code %q, got %v", tt.code, got)
			}
		})
	}
}

// A cursor the server (or anyone) closed returns no event and no error. Left
// alone the source reads nothing for ever.
func TestCDC_ClosedStreamIsAnError(t *testing.T) {
	t.Parallel()

	uri := os.Getenv("CONNECTION_URI")
	if uri == "" {
		t.Skip("CONNECTION_URI is not set")
	}

	client, err := mongo.Connect(t.Context(), options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Disconnect(t.Context()) })

	db := client.Database("test_iterator")
	_ = db.Collection(t.Name()).Drop(t.Context())
	if err := db.CreateCollection(t.Context(), t.Name()); err != nil {
		t.Fatal(err)
	}

	c, err := newCDC(t.Context(), db.Collection(t.Name()), nil)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := c.hasNext(t.Context()); ok || err != nil {
		t.Fatalf("an open, idle stream has nothing and no error, got %v %v", ok, err)
	}

	if err := c.changeStream.Close(t.Context()); err != nil {
		t.Fatal(err)
	}

	_, err = c.hasNext(t.Context())
	var coded *CodedError
	if !errors.As(err, &coded) || coded.Code != CodeStreamClosed {
		t.Fatalf("want code %q, got %v", CodeStreamClosed, err)
	}
}
