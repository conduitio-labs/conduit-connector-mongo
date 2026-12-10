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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/conduitio-labs/conduit-connector-mongo/common"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// changeStreamMaxAwait is how long the server holds a getMore on an idle change
// stream before it answers with an empty batch. The default is one second, which
// is how long every idle Read would take and how long Teardown would wait for it.
// The source backs off between idle reads anyway.
const changeStreamMaxAwait = 100 * time.Millisecond

// The supported Change Stream event operation types are listed below.
const (
	operationTypeInsert  = "insert"
	operationTypeUpdate  = "update"
	operationTypeReplace = "replace"
	operationTypeDelete  = "delete"

	// The events below end the stream. The server closes the cursor after them,
	// so they must reach the iterator: filtered out, the source reads nothing and
	// reports nothing, for ever.
	operationTypeDrop         = "drop"
	operationTypeRename       = "rename"
	operationTypeDropDatabase = "dropDatabase"
	operationTypeInvalidate   = "invalidate"
)

// MetadataFullDocumentLookup is the record metadata key set on an update whose
// post-update document could not be looked up because the document no longer
// existed when the lookup ran. Its value is [FullDocumentLookupMissing]. A delete
// event for the same key follows in the stream.
const MetadataFullDocumentLookup = "mongo.fullDocumentLookup"

// FullDocumentLookupMissing is the value of [MetadataFullDocumentLookup].
const FullDocumentLookupMissing = "missing"

// changeStreamMatchPipeline is a MongoDB Change Stream pipeline that returns
// the data events (insert, update, replace, delete) and the events that end
// the stream (drop, rename, dropDatabase, invalidate).
//
// Invariant 3: a data event type missing from this list is a record that is
// never delivered and never reported. replace used to be missing.
// guard: change-stream-replace tests=TestExternalState_ReplaceIsDelivered
// guard: change-stream-ends tests=TestExternalState_StreamEndsAreErrors
var changeStreamMatchPipeline = bson.D{
	{
		Key: "$match", Value: bson.M{
			"operationType": bson.M{"$in": []string{
				operationTypeInsert,
				operationTypeUpdate,
				operationTypeReplace,
				operationTypeDelete,
				operationTypeDrop,
				operationTypeRename,
				operationTypeDropDatabase,
				operationTypeInvalidate,
			}},
		},
	},
}

// changeStreamEvent defines a Change Stream event type.
// It consists of all fields sufficient to process inserts, updates, and deletes.
type changeStreamEvent struct {
	// ID is a BSON object which serves as an identifier for the Change Stream event.
	// This value is used as the resumeToken.
	ID bson.Raw `bson:"_id"`
	// DocumentKey contains the _id field of a document.
	DocumentKey map[string]any `bson:"documentKey"`
	// OperationType is the type of operation that the Change Stream reports.
	OperationType string `bson:"operationType"`
	// WallTime is the server date and time of the database operation.
	WallTime time.Time `bson:"wallTime"`
	// FullDocument contains all fields of a document.
	FullDocument map[string]any `bson:"fullDocument"`
	// Namespace is a namespace affected by the event.
	Namespace struct {
		// Database is the name of the database where the event occurred.
		Database string `bson:"db"`
		// Collection is the name of a collection where the event occurred.
		Collection string `bson:"coll"`
	} `bson:"ns"`
	// objectIDFields lists the fields of the event whose values are ObjectIDs; see
	// [common.MetadataObjectIDFields]. It is read from the raw event, where the type
	// is still known.
	objectIDFields []common.ObjectIDField
	// To is the namespace a collection was renamed to (rename events).
	To struct {
		Database   string `bson:"db"`
		Collection string `bson:"coll"`
	} `bson:"to"`
}

// toRecord converts the underlying [changeStreamEvent] to an [opencdc.Record].
func (e changeStreamEvent) toRecord(acceptRounded bool) (opencdc.Record, error) {
	// guard: record-number-exact tests=TestExternalState_Int64BeyondDoubleRange
	if !acceptRounded {
		if err := checkNumbers(e.FullDocument); err != nil {
			return opencdc.Record{}, err
		}
		if err := checkNumbers(e.DocumentKey); err != nil {
			return opencdc.Record{}, err
		}
	}

	position := &position{
		Mode:        modeCDC,
		ResumeToken: e.ID,
	}

	sdkPosition, err := position.marshalSDKPosition()
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("marshal position into opencdc.Position: %w", err)
	}

	// set the record metadata
	metadata := make(opencdc.Metadata)
	metadata.SetCollection(e.Namespace.Collection)
	metadata.SetCreatedAt(e.WallTime)
	// guard: objectid-marked tests=TestExternalState_MongoToMongoKeepsObjectIDs
	metadata[common.MetadataObjectIDFields] = common.EncodeObjectIDFields(e.objectIDFields)

	switch e.OperationType {
	case operationTypeInsert:
		return sdk.Util.Source.NewRecordCreate(
			sdkPosition, metadata, opencdc.StructuredData(e.DocumentKey), opencdc.StructuredData(e.FullDocument),
		), nil

	case operationTypeUpdate:
		// The change stream is opened with updateLookup: fullDocument is the
		// document as it is when the lookup runs, which may be later than this
		// event, and it is null when the document is already deleted. A null is
		// not an empty document: After stays nil and the metadata says why.
		if e.FullDocument == nil {
			metadata[MetadataFullDocumentLookup] = FullDocumentLookupMissing

			return sdk.Util.Source.NewRecordUpdate(
				sdkPosition, metadata, opencdc.StructuredData(e.DocumentKey), nil, nil,
			), nil
		}

		return sdk.Util.Source.NewRecordUpdate(
			sdkPosition, metadata, opencdc.StructuredData(e.DocumentKey), nil, opencdc.StructuredData(e.FullDocument),
		), nil

	case operationTypeReplace:
		// A replace carries the new document itself, no lookup is involved.
		return sdk.Util.Source.NewRecordUpdate(
			sdkPosition, metadata, opencdc.StructuredData(e.DocumentKey), nil, opencdc.StructuredData(e.FullDocument),
		), nil

	case operationTypeDelete:
		return sdk.SourceUtil{}.NewRecordDelete(
			sdkPosition, metadata, opencdc.StructuredData(e.DocumentKey), nil,
		), nil

	case operationTypeDrop, operationTypeRename, operationTypeDropDatabase, operationTypeInvalidate:
		// Fail closed: the stream is over. Nothing after this event on this
		// collection can be read with this position, and carrying on would mean
		// reading a collection that is not the one the position belongs to.
		return opencdc.Record{}, e.invalidatedError()

	default:
		// this shouldn't happen as we filter Change Stream events by operation type
		return opencdc.Record{}, errUnsupportedOperationType
	}
}

// invalidatedError returns the coded error for an event that ended the stream.
func (e changeStreamEvent) invalidatedError() error {
	what := e.OperationType
	switch e.OperationType {
	case operationTypeDrop:
		what = fmt.Sprintf("collection %q was dropped", e.Namespace.Collection)
	case operationTypeRename:
		what = fmt.Sprintf("collection %q was renamed to %q", e.Namespace.Collection, e.To.Collection)
	case operationTypeDropDatabase:
		what = fmt.Sprintf("database %q was dropped", e.Namespace.Database)
	case operationTypeInvalidate:
		what = "the change stream was invalidated (collection dropped or renamed)"
	}

	return newCodedError(CodeStreamInvalidated,
		what+"; every change before it was delivered, nothing after it can be read with this position",
		"recreate the collection and reset the pipeline position to read it again from a new snapshot; "+
			"records already delivered will be delivered again",
		nil)
}

// cdc implements a Change Data Capture iterator for the MongoDB.
// It works by creating and listening to a MongoDB [Change Stream].
//
// [Change Stream]: https://www.mongodb.com/docs/manual/changeStreams/.
type cdc struct {
	changeStream *mongo.ChangeStream
	// acceptRounded lets int64 values beyond 2^53 through; see [checkNumbers].
	acceptRounded bool
}

// newCDC creates a new instance of the [cdc].
func newCDC(ctx context.Context, collection *mongo.Collection, position *position) (*cdc, error) {
	changeStream, err := createChangeStream(ctx, collection, position)
	if err != nil {
		return nil, fmt.Errorf("create change stream: %w", err)
	}

	return &cdc{
		changeStream: changeStream,
	}, nil
}

// hasNext checks whether the [cdc] iterator has records to return or not.
func (c *cdc) hasNext(ctx context.Context) (bool, error) {
	if c.changeStream.TryNext(ctx) {
		return true, nil
	}

	if err := c.changeStream.Err(); err != nil {
		return false, classifyChangeStreamError(err)
	}

	// guard: change-stream-closed tests=TestCDC_ClosedStreamIsAnError
	// A cursor the server has closed returns no event and no error. Reading it
	// again returns the same, for ever.
	if c.changeStream.ID() == 0 {
		return false, newCodedError(CodeStreamClosed,
			"the server closed the change stream cursor and no event says why",
			"restart the pipeline; if it repeats, reset the pipeline position", nil)
	}

	return false, nil
}

// classifyChangeStreamError maps the server errors that mean "this resume
// point cannot be used" to stable codes. Any other error is returned as is.
func classifyChangeStreamError(err error) error {
	var coded *CodedError
	if errors.As(err, &coded) {
		return err
	}

	var se mongo.ServerError
	if !errors.As(err, &se) {
		return err
	}

	switch {
	case se.HasErrorCode(serverCodeChangeStreamHistoryLost):
		return newCodedError(CodeResumeHistoryLost,
			"the resume token is older than the oldest entry in the oplog, so changes made since the last "+
				"delivered record are gone",
			"reset the pipeline position to read the collection again from a new snapshot, and size the "+
				"oplog (replSetResizeOplog) for the longest outage you accept",
			err)
	case se.HasErrorCode(serverCodeChangeStreamFatalError), se.HasErrorCode(serverCodeInvalidResumeToken):
		return newCodedError(CodeResumeTokenInvalid,
			"the server rejected the resume token; the collection was probably dropped and recreated, "+
				"or the position belongs to another deployment",
			"reset the pipeline position to read the collection again from a new snapshot",
			err)
	}

	return err
}

// next returns the next record.
func (c *cdc) next(_ context.Context) (opencdc.Record, error) {
	var event changeStreamEvent
	if err := c.changeStream.Decode(&event); err != nil {
		return opencdc.Record{}, fmt.Errorf("decode change stream event: %w", err)
	}

	event.objectIDFields = eventObjectIDFields(c.changeStream.Current)

	record, err := event.toRecord(c.acceptRounded)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("convert event to opencdc.Record: %w", err)
	}

	return record, nil
}

// eventObjectIDFields returns the ObjectIDs in the key and the document of a raw
// change stream event, as one list.
func eventObjectIDFields(event bson.Raw) []common.ObjectIDField {
	var fields []common.ObjectIDField
	for _, field := range []string{"documentKey", "fullDocument"} {
		v, err := event.LookupErr(field)
		if err != nil || v.Type != bson.TypeEmbeddedDocument {
			continue
		}
		fields = common.ObjectIDFieldsOf(v.Document(), fields)
	}

	return dedupe(fields)
}

// dedupe drops the fields whose path was already listed: the _id of the key and the
// _id of the document are one field.
func dedupe(in []common.ObjectIDField) []common.ObjectIDField {
	seen := make(map[string]bool, len(in))
	out := in[:0:0]
	for _, f := range in {
		k, _ := json.Marshal(f.Path) //nolint:errchkjson // strings and ints only
		if !seen[string(k)] {
			seen[string(k)] = true
			out = append(out, f)
		}
	}

	return out
}

// stop stops the iterator.
func (c *cdc) stop(ctx context.Context) error {
	if c.changeStream != nil {
		if err := c.changeStream.Close(ctx); err != nil {
			return fmt.Errorf("close change stream: %w", err)
		}
	}

	return nil
}

// createChangeStream creates a MongoDB Change Stream for a provided collection.
// The resulting Change Stream will listen to events only with the following
// operation types: insert, update and delete.
//
// If a provided [position] is not empty and it has a resumeToken, the Change Stream
// will start listening to events from that particular position.
func createChangeStream(
	ctx context.Context,
	collection *mongo.Collection,
	position *position,
) (*mongo.ChangeStream, error) {
	// the UpdateLookup option includes a delta describing the changes to the document
	// and a copy of the entire document that was changed
	opts := options.ChangeStream().
		SetFullDocument(options.UpdateLookup).
		SetMaxAwaitTime(changeStreamMaxAwait)

	// if a position is not nil and its resumeToken is not empty,
	// we'll start listening to the Change Stream from that particular position
	if position != nil && position.ResumeToken != nil {
		opts = opts.SetResumeAfter(position.ResumeToken)
	}

	changeStream, err := collection.Watch(ctx, mongo.Pipeline{changeStreamMatchPipeline}, opts)
	if err != nil {
		return nil, fmt.Errorf(
			"create change stream on the %q collection: %w", collection.Name(), classifyChangeStreamError(err),
		)
	}

	return changeStream, nil
}
