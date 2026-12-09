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
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	// typeNumber is the $type alias of every numeric BSON type.
	typeNumber = "number"
	// opGreater is the $gt query operator.
	opGreater = "$gt"
)

// idFieldName is a reserved name for use as a primary key in MongoDB.
const idFieldName = "_id"

// snapshot is a snapshot iterator for the MongoDB source connector.
type snapshot struct {
	collection    *mongo.Collection
	orderingField string
	batchSize     int
	cursor        *mongo.Cursor
	position      *position
	// orderingFieldMaxValue is a max value of an ordering field
	// at the start of the snapshot. The snapshot iterator will only
	// grab fields with ordering field value less than or equal to this value.
	orderingFieldMaxValue any
	// resumeToken is needed for resuming the connector (particularly the CDC iterator)
	// after a pause that occurs just after the snapshot is completed.
	// That's why this value is stored in a snapshot position.
	resumeToken bson.Raw
	// polling defines if the snapshot is used to detect insertions
	// by polling for new documents in case CDC is not possible.
	polling bool
}

// snapshotParams is an incoming params for the [newSnapshot] function.
type snapshotParams struct {
	collection    *mongo.Collection
	orderingField string
	batchSize     int
	position      *position
	resumeToken   bson.Raw
}

// newSnapshot creates a new instance of the [snapshot] iterator.
func newSnapshot(ctx context.Context, params snapshotParams) (*snapshot, error) {
	var orderingFieldMaxValue any

	switch pos := params.position; {
	case pos != nil && params.position.MaxElement != nil:
		orderingFieldMaxValue = params.position.MaxElement

	default:
		var err error
		orderingFieldMaxValue, err = getMaxFieldValue(ctx, params.collection, params.orderingField)
		if err != nil && !errors.Is(err, errNoDocuments) {
			return nil, fmt.Errorf("get ordering field max value: %w", err)
		}

		if err == nil {
			if err := checkOrderingField(ctx, params.collection, params.orderingField); err != nil {
				return nil, err
			}
		}
	}

	return &snapshot{
		collection:            params.collection,
		orderingField:         params.orderingField,
		batchSize:             params.batchSize,
		position:              params.position,
		orderingFieldMaxValue: orderingFieldMaxValue,
		resumeToken:           params.resumeToken,
	}, nil
}

// newPollingSnapshot creates a new instance of the [snapshot] iterator prepared for polling.
func newPollingSnapshot(ctx context.Context, params snapshotParams) (*snapshot, error) {
	pos := params.position
	if pos == nil || pos.Mode == modeSnapshot {
		orderingFieldMaxValue, err := getMaxFieldValue(ctx, params.collection, params.orderingField)
		if err != nil && !errors.Is(err, errNoDocuments) {
			return nil, fmt.Errorf("get ordering field max value: %w", err)
		}

		pos = &position{
			Mode:    modeCDC,
			Element: orderingFieldMaxValue,
		}
	}

	return &snapshot{
		collection:    params.collection,
		orderingField: params.orderingField,
		batchSize:     params.batchSize,
		position:      pos,
		polling:       true,
	}, nil
}

// hasNext checks whether the snapshot iterator has records to return or not.
func (s *snapshot) hasNext(ctx context.Context) (bool, error) {
	if s.cursor != nil && s.cursor.TryNext(ctx) {
		return true, nil
	}

	if err := s.loadBatch(ctx); err != nil {
		return false, fmt.Errorf("load batch: %w", err)
	}

	return s.cursor.TryNext(ctx), s.cursor.Err()
}

// next returns the next record.
func (s *snapshot) next(_ context.Context) (opencdc.Record, error) {
	var element map[string]any
	if err := s.cursor.Decode(&element); err != nil {
		return opencdc.Record{}, fmt.Errorf("decode element: %w", err)
	}

	// guard: snapshot-null-ordering-value tests=TestSnapshot_OrderingFieldUnusable
	// A document with no value to page on makes the next page start where this
	// one did: the same documents are read again, for ever.
	if element[s.orderingField] == nil {
		return opencdc.Record{}, newCodedError(CodeSnapshotOrderingField,
			fmt.Sprintf("a document has no value in orderingField %q, so the snapshot cannot continue after it",
				s.orderingField),
			"set orderingField to a field present in every document, for example _id, or add the value", nil)
	}

	// if the snapshot is polling new items,
	// we mark its position as CDC to identify it during pauses correctly
	mode := modeSnapshot
	if s.polling {
		mode = modeCDC
	}

	// try to create and marshal the record position
	position := &position{
		Mode:        mode,
		Element:     element[s.orderingField],
		ElementID:   element[idFieldName],
		MaxElement:  s.orderingFieldMaxValue,
		ResumeToken: s.resumeToken,
	}

	sdkPosition, err := position.marshalSDKPosition()
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("marshal sdk position: %w", err)
	}

	s.position = position

	// set the record metadata
	metadata := make(opencdc.Metadata)
	metadata.SetCollection(s.collection.Name())
	metadata.SetCreatedAt(time.Now())

	if s.polling {
		return sdk.Util.Source.NewRecordCreate(
			sdkPosition,
			metadata,
			opencdc.StructuredData{idFieldName: element[idFieldName]},
			opencdc.StructuredData(element),
		), nil
	}

	return sdk.Util.Source.NewRecordSnapshot(
		sdkPosition,
		metadata,
		opencdc.StructuredData{idFieldName: element[idFieldName]},
		opencdc.StructuredData(element),
	), nil
}

// stop stops the iterator.
func (s *snapshot) stop(ctx context.Context) error {
	if s.cursor != nil {
		if err := s.cursor.Close(ctx); err != nil {
			return fmt.Errorf("close cursor: %w", err)
		}
	}

	return nil
}

// loadBatch finds a batch of documents in a MongoDB collection, based on the snapshot's
// collection, orderingField, batchSize, and the current position.
//
// Invariant 3: the page boundary must not skip a document. Paging on
// {orderingField: {$gt: last}} skips every remaining document that shares the
// last value when the field is not unique (50 documents in 5 groups, batch 7:
// 35 delivered). Rows are therefore ordered by (orderingField, _id) and the next
// page starts after the pair.
// guard: snapshot-tiebreak tests=TestSnapshot_DuplicateOrderingValues
func (s *snapshot) loadBatch(ctx context.Context) error {
	sort := bson.D{{Key: s.orderingField, Value: 1}}
	if s.orderingField != idFieldName {
		sort = append(sort, bson.E{Key: idFieldName, Value: 1})
	}

	opts := options.Find().SetSort(sort).SetLimit(int64(s.batchSize))

	cursor, err := s.collection.Find(ctx, s.batchFilter(), opts)
	if err != nil {
		return fmt.Errorf("execute find: %w", err)
	}

	s.cursor = cursor

	return nil
}

// batchFilter returns the filter of the next page.
func (s *snapshot) batchFilter() bson.M {
	var conditions bson.A

	// if the snapshot ordering field max value is not nil,
	// we'll ask for documents that are less or equal to that value
	if s.orderingFieldMaxValue != nil {
		conditions = append(conditions, bson.M{s.orderingField: bson.M{"$lte": s.orderingFieldMaxValue}})
	}

	// if the snapshot position is not nil and its element is not empty,
	// we'll do cursor-based pagination and ask for documents that follow the element
	if s.position != nil && s.position.Element != nil {
		conditions = append(conditions, s.after())
	}

	switch len(conditions) {
	case 0:
		return bson.M{}
	case 1:
		if m, ok := conditions[0].(bson.M); ok {
			return m
		}
	}

	return bson.M{"$and": conditions}
}

// after returns the condition for the documents that follow the position.
func (s *snapshot) after() bson.M {
	element := s.position.Element

	switch {
	case s.orderingField == idFieldName:
		return bson.M{idFieldName: bson.M{opGreater: element}}

	case s.position.ElementID != nil:
		return bson.M{"$or": bson.A{
			bson.M{s.orderingField: bson.M{opGreater: element}},
			bson.M{"$and": bson.A{
				bson.M{s.orderingField: element},
				bson.M{idFieldName: bson.M{opGreater: s.position.ElementID}},
			}},
		}}

	default:
		// A position written before ElementID existed. Re-reading the documents
		// that share the last value delivers some twice (at-least-once); the
		// old condition skipped them.
		return bson.M{s.orderingField: bson.M{"$gte": element}}
	}
}

// typeAlias returns the $type alias of the BSON types an orderingField may hold.
// All numeric types share one comparison bracket, so they share one alias.
func typeAlias(value bson.RawValue) (string, bool) {
	switch value.Type {
	case bson.TypeDouble, bson.TypeInt32, bson.TypeInt64, bson.TypeDecimal128:
		return typeNumber, true
	case bson.TypeString:
		return "string", true
	case bson.TypeObjectID:
		return "objectId", true
	case bson.TypeDateTime:
		return "date", true
	case bson.TypeTimestamp:
		return "timestamp", true
	case bson.TypeBoolean:
		return "bool", true
	case bson.TypeBinary:
		return "binData", true
	default:
		return "", false
	}
}

// checkOrderingField fails closed when the snapshot cannot reach every document.
//
// The snapshot reads {orderingField: {$lte: max}} in order. A document with no
// value in that field, a null, or a value of another BSON type than the maximum
// falls outside the comparison and is never read, with no error.
//
// Invariant 3: a document that is neither delivered nor reported is a loss.
// guard: snapshot-ordering-field-check tests=TestSnapshot_OrderingFieldUnusable
func checkOrderingField(ctx context.Context, collection *mongo.Collection, field string) error {
	maxDoc := collection.FindOne(ctx, bson.M{}, options.FindOne().SetSort(bson.M{field: -1}))

	raw, err := maxDoc.Raw()
	if err != nil {
		return fmt.Errorf("read the document with the largest %q: %w", field, err)
	}

	value, err := raw.LookupErr(strings.Split(field, ".")...)
	if err != nil {
		return orderingFieldError(field, 0, "") // the "largest" has none: every document lacks it, or it sorts first
	}

	alias, ok := typeAlias(value)
	if !ok {
		return newCodedError(CodeSnapshotOrderingField,
			fmt.Sprintf("orderingField %q holds %s values, which cannot be paged in order", field, value.Type),
			"set orderingField to a field of numbers, strings, dates or ObjectIds present in every document, "+
				"for example _id", nil)
	}

	n, err := collection.CountDocuments(ctx, bson.M{field: bson.M{"$not": bson.M{"$type": alias}}})
	if err != nil {
		return fmt.Errorf("count documents without a usable %q: %w", field, err)
	}

	if n > 0 {
		return orderingFieldError(field, n, alias)
	}

	return nil
}

func orderingFieldError(field string, n int64, alias string) error {
	msg := fmt.Sprintf("orderingField %q is missing, null or not a %s in %d documents; "+
		"the snapshot would skip them without a trace", field, alias, n)
	if alias == "" {
		msg = fmt.Sprintf("orderingField %q is missing from the document that sorts last; "+
			"the snapshot would skip documents without a trace", field)
	}

	return newCodedError(CodeSnapshotOrderingField, msg,
		"set orderingField to a field present in every document with one type, for example _id, "+
			"or add the value to those documents", nil)
}

// getMaxFieldValue returns the maximum field value that can be found in a MongoDB collection.
func getMaxFieldValue(ctx context.Context, collection *mongo.Collection, fieldName string) (any, error) {
	documentCount, err := collection.CountDocuments(ctx, bson.M{})
	if err != nil {
		return nil, fmt.Errorf("count collection documents: %w", err)
	}

	// if a collection doesn't have any documents,
	// we'll return the errNoDocuments error and just skip the snapshot step.
	if documentCount == 0 {
		return nil, errNoDocuments
	}

	// this is the way we can get the maximum value of a specific field
	opts := options.Find().SetSort(bson.M{fieldName: -1}).SetLimit(1)

	cursor, err := collection.Find(ctx, bson.M{}, opts)
	if err != nil {
		return nil, fmt.Errorf("execute find: %w", err)
	}

	if !cursor.TryNext(ctx) {
		if cursor.Err() != nil {
			return nil, fmt.Errorf("cursor: %w", cursor.Err())
		}

		return nil, errMaxFieldValueNotFound
	}

	var element map[string]any
	if err := cursor.Decode(&element); err != nil {
		return nil, fmt.Errorf("decode cursor element: %w", err)
	}

	return element[fieldName], nil
}
