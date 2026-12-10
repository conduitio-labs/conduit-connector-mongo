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

package writer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/conduitio-labs/conduit-connector-mongo/common"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	// idFieldName contains default reserved primary key from MongoDB.
	idFieldName = "_id"

	// setCommand is the update operator of the merge mode.
	setCommand = "$set"

	// metadataFullDocumentLookup is the metadata key the source sets on an update
	// whose document was already deleted when the lookup ran. Kept in step with
	// iterator.MetadataFullDocumentLookup in the source package.
	metadataFullDocumentLookup = "mongo.fullDocumentLookup"
	// fullDocumentLookupMissing is its value.
	fullDocumentLookupMissing = "missing"
)

// Stable error codes returned by the destination. They are part of the
// connector's public contract: operators and tools match on the code, not on the
// message. Each one is documented in the README with what to do.
const (
	// CodeKeyMissing: an update or delete has no key to find the document by.
	CodeKeyMissing = "mongo.destination.key_missing"
	// CodeEmptyPayload: a create or update has no document to write.
	CodeEmptyPayload = "mongo.destination.empty_payload"
	// CodeUpdateModeRequired: updateMode is not set.
	CodeUpdateModeRequired = "mongo.destination.update_mode_required"
	// CodeNumberNotRepresentable: a number in a record cannot be stored exactly.
	CodeNumberNotRepresentable = "mongo.destination.number_not_representable"
	// CodeObjectIDCoercionRequired: objectIdCoercion is not set.
	CodeObjectIDCoercionRequired = "mongo.destination.object_id_coercion_required"
	// CodeObjectIDMetadataInvalid: mongo.objectIdFields cannot be read.
	CodeObjectIDMetadataInvalid = "mongo.destination.object_id_metadata_invalid"
	// CodeObjectIDPathMissing: a field listed as an ObjectID is not in the record.
	CodeObjectIDPathMissing = "mongo.objectid.path_missing"
	// CodeObjectIDValueChanged: a field listed as an ObjectID holds another value.
	CodeObjectIDValueChanged = "mongo.objectid.value_changed"
	// CodeDuplicateKey: a unique index other than _id rejected the document.
	CodeDuplicateKey = "mongo.destination.duplicate_key"
)

// ErrEmptyKey is returned when a record has no key.
//
// Errors now also carry the code [CodeKeyMissing]; both match with errors.Is and
// errors.As.
var ErrEmptyKey = errors.New("empty key")

// CodedError is an error with a stable code, a message and a suggested fix.
type CodedError struct {
	Code string
	Msg  string
	Fix  string
	Err  error
}

// Error implements error.
func (e *CodedError) Error() string {
	s := fmt.Sprintf("%s: %s", e.Code, e.Msg)
	if e.Fix != "" {
		s += " (fix: " + e.Fix + ")"
	}
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}

	return s
}

// Unwrap returns the wrapped error.
func (e *CodedError) Unwrap() error { return e.Err }

// Is makes a key error match [ErrEmptyKey].
func (e *CodedError) Is(target error) bool {
	return errors.Is(ErrEmptyKey, target) && e.Code == CodeKeyMissing
}

// Writer implements a writer logic for the MongoDB destination.
//
// Every write is idempotent: a record delivered twice leaves the collection as
// one delivery would (invariant 3, at-least-once). Creates replace the document
// by key, upserting it; updates replace it (or merge into it, see [UpdateMode]),
// creating it when missing; deletes of a missing document succeed.
type Writer struct {
	collection *mongo.Collection
	mode       UpdateMode
	coercion   ObjectIDCoercion
}

// UpdateMode is how an update record is applied.
type UpdateMode string

// The update modes.
const (
	// UpdateModeReplace writes the record's document over the stored one.
	UpdateModeReplace UpdateMode = "replace"
	// UpdateModeMerge sets the fields the record carries and keeps the others.
	UpdateModeMerge UpdateMode = "merge"
)

// ObjectIDCoercion is what the writer does with a hex string in a record that does
// not say which of its fields are ObjectIDs.
type ObjectIDCoercion string

// The coercion modes.
const (
	// ObjectIDHexStrings converts every 24-character hex string, in any field, to
	// an ObjectID.
	ObjectIDHexStrings ObjectIDCoercion = "hexStrings"
	// ObjectIDNone keeps every string a string.
	ObjectIDNone ObjectIDCoercion = "none"
)

// WithObjectIDCoercion sets how records without mongo.objectIdFields are written.
// The default is [ObjectIDNone].
func WithObjectIDCoercion(mode ObjectIDCoercion) Option {
	return func(w *Writer) {
		if mode != "" {
			w.coercion = mode
		}
	}
}

// Option configures a [Writer].
type Option func(*Writer)

// WithUpdateMode sets how update records are applied. The default is
// [UpdateModeReplace].
func WithUpdateMode(mode UpdateMode) Option {
	return func(w *Writer) {
		if mode != "" {
			w.mode = mode
		}
	}
}

// NewWriter creates a new instance of the [Writer].
func NewWriter(collection *mongo.Collection, opts ...Option) *Writer {
	writer := &Writer{
		collection: collection,
		mode:       UpdateModeReplace,
		coercion:   ObjectIDNone,
	}
	for _, opt := range opts {
		opt(writer)
	}

	return writer
}

// Write writes a record to the collection.
func (w *Writer) Write(ctx context.Context, record opencdc.Record) error {
	if err := sdk.Util.Destination.Route(ctx, record,
		w.upsert,
		w.update,
		w.delete,
		w.upsert,
	); err != nil {
		return fmt.Errorf("route %s: %w", record.Operation, err)
	}

	return nil
}

// upsert writes the record's document, replacing a document with the same key.
//
// Invariant 3: InsertOne made a record delivered twice (every crash replay) fail
// with E11000 and stopped the pipeline; this does not.
//
// guard: destination-upsert tests=TestWriter_RedeliveredCreateIsIdempotent
func (w *Writer) upsert(ctx context.Context, record opencdc.Record) error {
	doc, err := decodeDocument(record.Payload.After)
	if err != nil {
		return err
	}

	filter, err := keyFilter(record, doc)
	if err != nil {
		return err
	}

	if err := w.coerce(record, filter, doc); err != nil {
		return err
	}

	// no key at all: only a create can proceed, the server assigns an _id
	if len(filter) == 0 {
		if _, err := w.collection.InsertOne(ctx, bson.M(doc)); err != nil {
			return wrapWriteError("insert one", err)
		}

		return nil
	}

	return w.replace(ctx, filter, doc)
}

// update replaces the document the key names with the record's document, creating
// it if it is missing.
//
// Invariant 3 and 6: an update of a missing document used to match nothing and
// report success, and $set never removed a field, so the target kept fields the
// source had dropped.
//
// guard: destination-update-replaces tests=TestWriter_UpdateOfMissingDocumentCreatesIt|TestWriter_UpdateRemovesFields
func (w *Writer) update(ctx context.Context, record opencdc.Record) error {
	if record.Payload.After == nil {
		if record.Metadata[metadataFullDocumentLookup] == fullDocumentLookupMissing {
			// The source could not look the document up because it was already
			// deleted; the delete for the same key follows in the stream, and
			// that is what converges the target.
			sdk.Logger(ctx).Debug().Msg("update of a document already deleted at the source, skipped")

			return nil
		}

		return emptyPayload(record.Operation)
	}

	doc, err := decodeDocument(record.Payload.After)
	if err != nil {
		return err
	}

	filter, err := keyFilter(record, doc)
	if err != nil {
		return err
	}
	if len(filter) == 0 {
		return newKeyMissing()
	}

	if err := w.coerce(record, filter, doc); err != nil {
		return err
	}

	if w.mode == UpdateModeMerge {
		return w.merge(ctx, filter, doc)
	}

	return w.replace(ctx, filter, doc)
}

// merge sets the fields the record carries and keeps the others, creating the
// document when it is missing.
func (w *Writer) merge(ctx context.Context, filter, doc opencdc.StructuredData) error {
	delete(doc, idFieldName)

	update := bson.M{setCommand: bson.M(doc)}
	if len(doc) == 0 {
		// $set with no fields is an error on servers before 5.0; the filter's own
		// fields are what an upsert would insert, and setting them changes nothing
		update = bson.M{"$setOnInsert": bson.M(filter)}
	}

	if _, err := w.collection.UpdateOne(ctx, bson.M(filter), update, options.Update().SetUpsert(true)); err != nil {
		return wrapWriteError("update one", err)
	}

	return nil
}

func (w *Writer) replace(ctx context.Context, filter, doc opencdc.StructuredData) error {
	// the _id comes from the filter; a different one in the replacement is an error
	delete(doc, idFieldName)

	if _, err := w.collection.ReplaceOne(ctx, bson.M(filter), bson.M(doc), options.Replace().SetUpsert(true)); err != nil {
		return wrapWriteError("replace one", err)
	}

	return nil
}

func (w *Writer) delete(ctx context.Context, record opencdc.Record) error {
	filter, err := keyFilter(record, nil)
	if err != nil {
		return err
	}
	if len(filter) == 0 {
		return newKeyMissing()
	}

	if err := w.coerce(record, filter); err != nil {
		return err
	}

	// a document that is already gone is the state a delete asks for
	if _, err := w.collection.DeleteOne(ctx, bson.M(filter)); err != nil {
		return wrapWriteError("delete one", err)
	}

	return nil
}

// keyFilter returns the filter that names the record's document: the record key,
// or the _id of the document when the record has no key.
func keyFilter(record opencdc.Record, doc opencdc.StructuredData) (opencdc.StructuredData, error) {
	filter := make(opencdc.StructuredData)

	if record.Key != nil {
		if err := decodeJSON(record.Key.Bytes(), &filter); err != nil {
			return nil, fmt.Errorf("unmarshal keys: %w", err)
		}
	}

	if len(filter) == 0 {
		if id, ok := doc[idFieldName]; ok {
			filter[idFieldName] = id
		}
	}

	return filter, nil
}

func decodeDocument(data opencdc.Data) (opencdc.StructuredData, error) {
	if data == nil {
		return nil, emptyPayload("write")
	}

	doc := make(opencdc.StructuredData)
	if err := decodeJSON(data.Bytes(), &doc); err != nil {
		return nil, fmt.Errorf("unmarshal payload: %w", err)
	}
	if doc == nil { // the JSON null
		return nil, emptyPayload("write")
	}

	return doc, nil
}

func emptyPayload(op any) error {
	return &CodedError{
		Code: CodeEmptyPayload,
		Msg:  fmt.Sprintf("the %s record has no document to write", op),
		Fix:  "check the pipeline: a processor may have removed the payload",
	}
}

func newKeyMissing() error {
	return &CodedError{
		Code: CodeKeyMissing,
		Msg:  "the record has no key and its document has no _id, so the document cannot be found",
		Fix:  "make the source set the record key, or add a processor that sets it from _id",
	}
}

func wrapWriteError(what string, err error) error {
	if mongo.IsDuplicateKeyError(err) {
		return &CodedError{
			Code: CodeDuplicateKey,
			Msg:  "a unique index rejected the document",
			Fix: "the document clashes with another on a unique index other than _id; resolve the clash, " +
				"the record is retried from the same position",
			Err: fmt.Errorf("%s: %w", what, err),
		}
	}

	return fmt.Errorf("%s: %w", what, err)
}

// decodeJSON decodes a JSON object keeping integers exact. json.Unmarshal turns
// every number into a float64, so 9007199254740993 was stored as 9007199254740992
// (invariant 6). An integer literal is stored as an int64, anything else as a
// double. An integer literal beyond int64 cannot be stored exactly as either.
//
// guard: destination-int64-exact tests=TestWriter_Int64IsStoredExactly
func decodeJSON(data []byte, into *opencdc.StructuredData) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()

	var raw map[string]any
	if err := dec.Decode(&raw); err != nil {
		return fmt.Errorf("decode json: %w", err)
	}

	converted, err := convertNumbers(raw)
	if err != nil {
		return err
	}

	m, _ := converted.(map[string]any)
	*into = m

	return nil
}

func convertNumbers(v any) (any, error) {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i, nil
		}
		if !strings.ContainsAny(x.String(), ".eE") {
			return nil, &CodedError{
				Code: CodeNumberNotRepresentable,
				Msg:  fmt.Sprintf("the integer %s does not fit an int64 and cannot be stored exactly", x),
				Fix:  "send the value as a string, or keep it within the int64 range",
			}
		}
		f, err := x.Float64()
		if err != nil {
			return nil, &CodedError{
				Code: CodeNumberNotRepresentable, Msg: fmt.Sprintf("the number %s is out of range", x),
				Fix: "keep the value within the double range", Err: err,
			}
		}

		return f, nil

	case map[string]any:
		for k, e := range x {
			c, err := convertNumbers(e)
			if err != nil {
				return nil, err
			}
			x[k] = c
		}

		return x, nil

	case []any:
		for i, e := range x {
			c, err := convertNumbers(e)
			if err != nil {
				return nil, err
			}
			x[i] = c
		}

		return x, nil
	}

	return v, nil
}

// coerce turns the strings that are ObjectIDs into ObjectIDs, in place.
//
// The MongoDB source lists the fields whose values were ObjectIDs in
// mongo.objectIdFields, each with the hex string it held. Only those are converted,
// so a string that merely looks like an ObjectID stays a string. A listed field
// must still be in the record with the value it had: a processor that renamed it or
// changed its value would otherwise get an ObjectID where the list no longer
// describes the record, or a hex string written as a string where it was one, and
// the write stops with a code instead. A record without the list (another source, or
// a processor removed the metadata) follows the objectIdCoercion setting.
//
// Invariant 6: no silent coercion.
// guard: objectid-listed-only tests=TestExternalState_MongoToMongoKeepsObjectIDs
func (w *Writer) coerce(record opencdc.Record, roots ...opencdc.StructuredData) error {
	raw, marked := record.Metadata[common.MetadataObjectIDFields]
	if !marked {
		if w.coercion == ObjectIDHexStrings {
			for _, r := range roots {
				convertAllHex(r)
			}
		}

		return nil
	}

	fields, err := common.DecodeObjectIDFields(raw)
	if err != nil {
		return &CodedError{
			Code: CodeObjectIDMetadataInvalid, Msg: "the record's mongo.objectIdFields cannot be read",
			Fix: "do not edit mongo.objectIdFields; remove it to write the record under objectIdCoercion", Err: err,
		}
	}

	// guard: objectid-path-missing tests=TestWriter_ObjectIDFieldsMetadata
	for _, f := range fields {
		found := false

		for _, r := range roots {
			ok, err := convertField(r, f)
			if err != nil {
				return err
			}
			found = found || ok
		}

		if !found {
			return &CodedError{
				Code: CodeObjectIDPathMissing,
				Msg: fmt.Sprintf("mongo.objectIdFields lists %s as an ObjectID but the record has no such field",
					pathString(f.Path)),
				Fix: "a processor renamed or removed the field: it must update or remove mongo.objectIdFields too; " +
					"without the metadata the record is written under objectIdCoercion",
			}
		}
	}

	return nil
}

func pathString(path []any) string {
	b, _ := json.Marshal(path) //nolint:errchkjson // strings and ints only

	return string(b)
}

// convertField converts the value at the field's path, and reports whether the
// path is in the document. It fails when the value is not the hex string the source
// listed.
func convertField(doc any, f common.ObjectIDField) (bool, error) {
	node := doc
	last := len(f.Path) - 1

	for i, step := range f.Path {
		if sd, ok := node.(opencdc.StructuredData); ok {
			node = map[string]any(sd)
		}

		var next any

		switch n := node.(type) {
		case map[string]any:
			key, ok := step.(string)
			if !ok {
				return false, nil
			}
			v, ok := n[key]
			if !ok {
				return false, nil
			}
			if i == last {
				oid, err := toObjectID(v, f)
				if err != nil {
					return true, err
				}
				n[key] = oid

				return true, nil
			}
			next = v

		case []any:
			idx, ok := step.(int)
			if !ok || idx >= len(n) {
				return false, nil
			}
			if i == last {
				oid, err := toObjectID(n[idx], f)
				if err != nil {
					return true, err
				}
				n[idx] = oid

				return true, nil
			}
			next = n[idx]

		default:
			return false, nil
		}

		node = next
	}

	return false, nil
}

func toObjectID(v any, f common.ObjectIDField) (primitive.ObjectID, error) {
	if str, ok := v.(string); ok && str == f.Hex {
		if oid, err := primitive.ObjectIDFromHex(str); err == nil {
			return oid, nil
		}
	}

	return primitive.NilObjectID, &CodedError{
		Code: CodeObjectIDValueChanged,
		Msg: fmt.Sprintf("mongo.objectIdFields lists %s as the ObjectID %s but the record holds %v (%T)",
			pathString(f.Path), f.Hex, v, v),
		Fix: "a processor changed the field: it must update or remove mongo.objectIdFields too; " +
			"without the metadata the record is written under objectIdCoercion",
	}
}

// convertAllHex converts every 24-character hex string in the value, in place.
func convertAllHex(node any) {
	switch n := node.(type) {
	case opencdc.StructuredData:
		convertAllHex(map[string]any(n))
	case map[string]any:
		for k, v := range n {
			if str, ok := v.(string); ok {
				if oid, err := primitive.ObjectIDFromHex(str); err == nil {
					n[k] = oid
				}

				continue
			}
			convertAllHex(v)
		}
	case []any:
		for i, v := range n {
			if str, ok := v.(string); ok {
				if oid, err := primitive.ObjectIDFromHex(str); err == nil {
					n[i] = oid
				}

				continue
			}
			convertAllHex(v)
		}
	}
}
