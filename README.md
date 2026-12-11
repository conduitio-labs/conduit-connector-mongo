# Conduit Connector MongoDB

The [MongoDB](https://www.mongodb.com/) connector is one of Conduit plugins. It
provides both, a source and a destination MongoDB connector.

<!-- readmegen:description -->
## Source

The MongoDB Source Connector connects to a MongoDB with the provided `uri`, `db`
and `collection` and starts creating records for each change detected in a
collection.

Upon starting, the Source takes a snapshot of a given collection in the
database, then switches into CDC mode. In CDC mode, the plugin reads events from
a [Change Stream](https://www.mongodb.com/docs/manual/changeStreams/). In order
for this to work correctly, your MongoDB instance must
meet [the criteria](https://www.mongodb.com/docs/manual/changeStreams/#availability)
specified on the official website.

### Snapshot Capture

When the connector first starts, snapshot mode is enabled. The connector reads
all rows of a collection in batches using
a [cursor-based](https://www.mongodb.com/docs/drivers/go/current/fundamentals/crud/read-operations/cursor/)
pagination,
limiting the rows by `batchSize`. The connector stores the last processed
element value of an `orderingColumn` in a position, so the snapshot process can
be paused and resumed without losing data. Once all rows in that initial
snapshot are read the connector switches into CDC mode.

This behavior is enabled by default, but can be turned off by adding
`"snapshot": false` to the Source configuration.

### Change Data Capture

The connector implements CDC features for MongoDB by using a Change Stream that
listens to changes in the configured collection. Every detected change is
converted into a record and returned in the call to `Read`. If there is no
available record when `Read` is called, the connector returns
`sdk.ErrBackoffRetry` error.

The connector stores a `resumeToken` of every Change Stream event in a position,
so the CDC process is resumable. It never acknowledges anything to MongoDB: the
position is the only state, and Conduit persists it after the destination has
acknowledged the record, so a restart delivers every change at least once.

Events and what the record holds:

| event | record |
| --- | --- |
| `insert` | `create`, `After` is the new document |
| `update` | `update`, `After` is the document **as it is when the lookup runs** (`updateLookup`), which can be later than the event. `Before` is always empty. |
| `update`, document already deleted | `update` with an empty `After` and the metadata `mongo.fullDocumentLookup=missing`. A `delete` for the same key follows. |
| `replace` (`replaceOne`, `findOneAndReplace`) | `update`, `After` is the new document. |
| `delete` | `delete`, the key only. |
| `drop`, `rename`, `dropDatabase`, `invalidate` | the source stops with `mongo.stream.invalidated` after delivering everything before the event. |

Changes to one document arrive in the order they were made.

### Position format

The position of a snapshot holds its cursor as typed BSON values (`version: 2`),
so a date, a Decimal128, an int64, an ObjectID and a string that looks like one
resume as the type they had. Positions written by earlier versions (no
`version`) hold the cursor as plain JSON; on resume the source asks the
collection which type the cursor had, and stops with `mongo.position.ambiguous`
when it cannot tell. There is no safe rollback from v0.4.0 to
v0.3.1: v0.3.1 drops `replace` events and goes silent after a collection drop on
a change stream position, and can skip documents on a snapshot position when
`orderingField` is not unique. If something is wrong, fix forward on v0.4.0 or
later. See [`docs/releases/v0.4.0.md`](https://github.com/ConduitIO/conduit-connector-mongo/blob/v0.4.0/docs/releases/v0.4.0.md), "Do not roll
back".

### ObjectIDs

The payload carries an ObjectID as its 24-character hex string, so a
destination that is not MongoDB sees plain strings. The record metadata
`mongo.objectIdFields` says which fields were ObjectIDs, so a MongoDB
destination can write them back as ObjectIDs without turning other strings that
look like one into ObjectIDs. Its value is JSON, format version 2:
`{"v":2,"fields":[{"path":["_id"],"hex":"507f..."},{"path":["arr",0],"hex":"..."}]}`.
A `path` is the keys from the root to the value as a JSON array: a document key
is a string (any string, an empty or a dotted one too), an array index is a
number. `hex` is the value the field held. The paths of the key and of the
payload share one list. Every record carries the metadata, with an empty list
when it holds no ObjectID.

### Starting with no position

Conduit has no command that resets a position. A source starts with none when
its connector is new: change the `id` of the source connector in the pipeline
file (keeping the id keeps the position) and apply the file. With the Conduit
CLI (the commands exist from Conduit v0.17, and the flag
`--allow-position-reset` from v0.22.2: before that the flag is an error and
`apply` deletes the old position silently, so leave the flag out and read the
plan `deploy` prints), on a pipeline that is stopped:

```
conduit pipelines stop PIPELINE_ID
# edit the pipeline file: give the source connector a new id, for example mongo-source-2
conduit pipelines deploy pipeline.yaml
conduit pipelines apply pipeline.yaml --yes --allow-position-reset
conduit pipelines start PIPELINE_ID
```

From v0.22.2 `deploy` prints the plan, including a warning that applying it
deletes the stored position of the old source connector, and `apply` refuses
that plan unless `--allow-position-reset` is given. The new source takes a snapshot (when
`snapshot` is true) and then follows the change stream, so records that already
reached the destination are delivered again. They do not remove what the
destination holds that the source no longer has: see the v0.4.0 release notes
for the procedure that does.

### Error codes

| code | meaning | what to do |
| --- | --- | --- |
| `mongo.stream.invalidated` | The collection was dropped or renamed, or its database was dropped. Everything before the event was delivered. | Recreate the collection and start the source with no position (see "Starting with no position") to read it from a new snapshot. Records already delivered are delivered again. |
| `mongo.cdc.unsupported` | The server rejected the change stream (Azure CosmosDB for MongoDB). | Use a server with change streams, or set `polling.acceptMissedUpdatesDeletesAndLateInserts` only if you accept missed updates, deletes and late inserts. |
| `mongo.stream.closed` | The server closed the change stream cursor and no event says why. | Restart the pipeline. If it repeats, start the source with no position (see "Starting with no position"). |
| `mongo.resume.history_lost` | The position's resume token is older than the oplog, so changes since the last delivered record are gone. | Start the source with no position (see "Starting with no position") to read from a new snapshot, and size the oplog (`replSetResizeOplog`) for the longest outage you accept. |
| `mongo.snapshot.ordering_field_unusable` | Some documents have no value in `orderingField`, a null, or a value of another type than the largest one, so the snapshot would skip them. Checked once, when a snapshot starts. | Use a field every document has with one type (the default `_id`), or add the value. |
| `mongo.record.number_not_representable` | A document holds an int64 beyond 2^53. Conduit sends structured data as a protobuf `Struct`, whose numbers are doubles, so it would arrive as a different number. | Keep the value below 2^53 or store it as a string, or set `acceptInt64RoundedToDouble` to accept the rounding. |
| `mongo.position.ambiguous` | The position was written by a version that kept the snapshot cursor as plain JSON, which lost its BSON type, and the collection cannot tell which type it had (the document was deleted, or the number was rounded). | Start the source with no position (see "Starting with no position") to read from a new snapshot. |
| `mongo.resume.token_invalid` | The server rejected the resume token (the collection was recreated, or the position belongs to another deployment). | Start the source with no position (see "Starting with no position") to read from a new snapshot. |

> **Warning**
>
> [Azure CosmosDB for MongoDB](https://learn.microsoft.com/en-us/azure/cosmos-db/mongodb/change-streams)
> has very limited support for Change Streams, so they cannot be used for CDC.
> The source stops with `mongo.cdc.unsupported` when the server rejects the
> change stream. The only fallback polls for documents whose ordering field is
> greater than the last one it read, so it never delivers an update or a delete
> and misses an insert whose ordering field is not greater than the last one
> read (a reviewer's probe: 1 of 3 late inserts was missed). It is off by
> default; set
> `polling.acceptMissedUpdatesDeletesAndLateInserts` to `true` only if you accept those losses.

### Key handling

The connector always uses the `_id` field as a key.

If the `_id` field is `bson.ObjectID` the connector converts it to a string when
transferring a record to a destination, otherwise, it leaves it unchanged.

## Destination

The MongoDB Destination takes a `opencdc.Record` and parses it into a valid
MongoDB query. The Destination is designed to handle different payloads and
keys. Because of this, each record is individually parsed and written.

### Collection name

Every record is written to the collection configured in `collection`. The
`opencdc.collection` metadata of a record is not used to pick a collection. The
collection must exist when the pipeline starts.

### Delivery semantics

Records are written one at a time, in order, and `Write` reports success for a
record only after MongoDB has acknowledged it with write concern `majority`
(unless the connection string sets `w`). A record that is delivered again after
a crash leaves the collection as one delivery would, so delivery is
at-least-once and the result is idempotent:

| record | what is written |
| --- | --- |
| `create`, `snapshot` | the document replaces any document with the same key, or is inserted. A record with no key and no `_id` is inserted and MongoDB assigns an `_id`. |
| `update`, `updateMode: replace` | the record's document replaces the stored one, so a field the source dropped is dropped here too. The document is created if it is missing. |
| `update`, `updateMode: merge` | the fields in the record are set and the others are kept. The document is created if it is missing. Use it when the source sends partial documents. |
| `update` with no document and `mongo.fullDocumentLookup=missing` | skipped: the MongoDB source sends it when the document was deleted before it could be read, and a `delete` for the key follows. |
| `delete` | the document with the key is deleted. A document that is already gone is not an error. |

**Ordering per key is required.** Updates create a missing document, so an
update that is delivered after the `delete` of its key brings the document
back. A pipeline must deliver the records of one key in order, which the
MongoDB source does. Do not feed the destination from a source that can
reorder the records of a key.

Integers are stored as `int64` and other numbers as doubles; an integer that
does not fit an `int64` is refused with `mongo.destination.number_not_representable`.
BSON types other than these (int32, Decimal128, dates) are not preserved by
the record format.

### ObjectIDs: `objectIdCoercion`

Records from the MongoDB source list their ObjectID fields in the metadata
`mongo.objectIdFields`; the destination converts exactly those fields to
ObjectIDs (the key and the payload, nested and array fields included) and keeps
every other string a string, whatever `objectIdCoercion` says. It checks the list
against the record, and stops the write with a code instead of converting
something the list no longer describes:

- a listed field that is not in the record (a processor renamed or removed it):
  `mongo.objectid.path_missing`;
- a listed field that holds a value other than the hex string the source listed:
  `mongo.objectid.value_changed`;
- a list the destination cannot read, or a version of it it does not know:
  `mongo.destination.object_id_metadata_invalid`.

A processor that renames or changes an ObjectID field must update or remove
`mongo.objectIdFields` too; without the metadata the record is written under
`objectIdCoercion`.

A record without the metadata (from another source, or after a processor removed
it) does not say which strings are ObjectIDs. `objectIdCoercion` decides, and it
has no default: the destination refuses to open
(`mongo.destination.object_id_coercion_required`) until it is set.
`hexStrings` converts every 24-character hex string, in any field, to an ObjectID,
which is what earlier versions did to every record; `none` keeps every string a
string.

**Upgrading.** Set `objectIdCoercion`. Pipelines from the MongoDB source of this
version need neither value to keep their ObjectIDs. If the source is an older
version of this connector, its records carry no list: use `hexStrings` to keep
the earlier behavior. Strings that only look like an ObjectID were rewritten as
ObjectIDs by earlier versions; they are no longer.

### Upgrading: `updateMode` has no default

`updateMode` must be set to `replace` or `merge`; the destination refuses to
open (`mongo.destination.update_mode_required`) until it is. `replace` writes
the record's document over the stored one and so deletes every field the record
does not carry: right for records with whole documents, such as the MongoDB
source's, and data loss for partial ones. `merge` sets the fields the record
carries and keeps the others: right for partial records, and it keeps fields a
source dropped. Earlier versions always used `merge` semantics without upserting.
To keep that behavior set `updateMode: merge`.

### Key handling

The connector uses all keys from an `opencdc.Record` when updating and deleting
documents. A record with no key is matched by the `_id` of its document.

If the `_id` field can be converted to a `bson.ObjectID`, the connector converts
it, otherwise, it uses it as it is.

### Error codes

| code | meaning | what to do |
| --- | --- | --- |
| `mongo.destination.key_missing` | An update or delete has no key and its document has no `_id`. | Make the source set the key, or add a processor that sets it from `_id`. |
| `mongo.destination.object_id_coercion_required` | `objectIdCoercion` is not set. | Set it to `hexStrings` or `none`; see "ObjectIDs: `objectIdCoercion`" above. |
| `mongo.destination.object_id_metadata_invalid` | `mongo.objectIdFields` cannot be read, or has a version this connector does not know. | Do not edit it; remove it to write the record under `objectIdCoercion`. |
| `mongo.objectid.path_missing` | A field listed in `mongo.objectIdFields` is not in the record. | A processor renamed or removed it: update or remove `mongo.objectIdFields` too. Without the metadata `objectIdCoercion` applies. |
| `mongo.objectid.value_changed` | A field listed in `mongo.objectIdFields` holds another value than the hex string listed. | Same: update or remove `mongo.objectIdFields`. |
| `mongo.destination.update_mode_required` | `updateMode` is not set. | Set it to `replace` or `merge`; see "Upgrading" above. |
| `mongo.destination.number_not_representable` | An integer in a record does not fit an `int64`. | Send it as a string or keep it within range. |
| `mongo.destination.empty_payload` | A create or update has no document. | Check for a processor that removes the payload. |
| `mongo.destination.duplicate_key` | A unique index other than `_id` rejected the document. | Resolve the clash. The record is retried from the same position. |<!-- /readmegen:description -->

### Source Configuration Parameters

<!-- readmegen:source.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "mongo"
        type: source
        settings:
          # Collection is the name of a collection the connector must write to
          # (destination) or read from (source).
          # Type: string
          # Required: yes
          collection: ""
          # DB is the name of a database the connector must work with.
          # Type: string
          # Required: yes
          db: ""
          # AcceptInt64RoundedToDouble lets documents that hold an int64 beyond
          # 2^53 through. Conduit sends structured data as a protobuf Struct,
          # whose numbers are doubles, so such a value arrives rounded
          # (9007199254740993 becomes 9007199254740992). Without this setting
          # the source stops with `mongo.record.number_not_representable` on the
          # first such document.
          # Type: bool
          # Required: no
          acceptInt64RoundedToDouble: "false"
          # AWSSessionToken is an AWS session token.
          # Type: string
          # Required: no
          auth.awsSessionToken: ""
          # DB is the name of a database that contains the user's authentication
          # data.
          # Type: string
          # Required: no
          auth.db: ""
          # Mechanism is the authentication mechanism.
          # Type: string
          # Required: no
          auth.mechanism: ""
          # Password is the user's password.
          # Type: string
          # Required: no
          auth.password: ""
          # TLSCAFile is the path to either a single or a bundle of certificate
          # authorities to trust when making a TLS connection.
          # Type: string
          # Required: no
          auth.tls.caFile: ""
          # TLSCertificateKeyFile is the path to the client certificate file or
          # the client private key file.
          # Type: string
          # Required: no
          auth.tls.certificateKeyFile: ""
          # Username is the username.
          # Type: string
          # Required: no
          auth.username: ""
          # BatchSize is the size of a document batch.
          # Type: int
          # Required: no
          batchSize: "1000"
          # OrderingField is the name of a field that is used for ordering
          # collection documents when capturing a snapshot. It must hold a value
          # of one type (numbers, strings, dates or ObjectIds) in every
          # document, or the source stops with
          # `mongo.snapshot.ordering_field_unusable`. It does not have to be
          # unique: ties are broken by `_id`.
          # Type: string
          # Required: no
          orderingField: "_id"
          # AcceptMissedUpdatesDeletesAndLateInserts lets the source poll for
          # new documents when the server does not support change streams (Azure
          # CosmosDB for MongoDB). Polling reads documents whose orderingField
          # is greater than the last one it saw, so it never delivers an update
          # or a delete, and misses an insert whose orderingField is not greater
          # than the last one read (a late insert). Without this setting the
          # source stops with `mongo.cdc.unsupported`.
          # Type: bool
          # Required: no
          polling.acceptMissedUpdatesDeletesAndLateInserts: "false"
          # Snapshot determines whether the connector will take a snapshot of
          # the entire collection before starting CDC mode.
          # Type: bool
          # Required: no
          snapshot: "true"
          # URI is the connection string. The URI can contain host names,
          # IPv4/IPv6 literals, or an SRV record.
          # Type: string
          # Required: no
          uri: "mongodb://localhost:27017"
          # Maximum delay before an incomplete batch is read from the source. 0
          # returns what is already queued without waiting.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0"
          # Maximum size of batch before it gets read from the source.
          # Type: int
          # Required: no
          sdk.batch.size: "100"
          # Specifies whether to use a schema context name. If set to false, no
          # schema context name will be used, and schemas will be saved with the
          # subject name specified in the connector (not safe because of name
          # conflicts).
          # Type: bool
          # Required: no
          sdk.schema.context.enabled: "true"
          # Schema context name to be used. Used as a prefix for all schema
          # subject names. If empty, defaults to the connector ID.
          # Type: string
          # Required: no
          sdk.schema.context.name: ""
          # Whether to extract and encode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # The subject of the key schema. If the record metadata contains the
          # field "opencdc.collection" it is prepended to the subject name and
          # separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.key.subject: "key"
          # Whether to extract and encode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
          # The subject of the payload schema. If the record metadata contains
          # the field "opencdc.collection" it is prepended to the subject name
          # and separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.payload.subject: "payload"
          # The type of the payload schema.
          # Type: string
          # Required: no
          sdk.schema.extract.type: "avro"
```
<!-- /readmegen:source.parameters.yaml -->

### Configuration

<!-- readmegen:destination.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "mongo"
        type: destination
        settings:
          # Collection is the name of a collection the connector must write to
          # (destination) or read from (source).
          # Type: string
          # Required: yes
          collection: ""
          # DB is the name of a database the connector must work with.
          # Type: string
          # Required: yes
          db: ""
          # AWSSessionToken is an AWS session token.
          # Type: string
          # Required: no
          auth.awsSessionToken: ""
          # DB is the name of a database that contains the user's authentication
          # data.
          # Type: string
          # Required: no
          auth.db: ""
          # Mechanism is the authentication mechanism.
          # Type: string
          # Required: no
          auth.mechanism: ""
          # Password is the user's password.
          # Type: string
          # Required: no
          auth.password: ""
          # TLSCAFile is the path to either a single or a bundle of certificate
          # authorities to trust when making a TLS connection.
          # Type: string
          # Required: no
          auth.tls.caFile: ""
          # TLSCertificateKeyFile is the path to the client certificate file or
          # the client private key file.
          # Type: string
          # Required: no
          auth.tls.certificateKeyFile: ""
          # Username is the username.
          # Type: string
          # Required: no
          auth.username: ""
          # ObjectIDCoercion is what the destination does with a hex string in a
          # record that does not list its ObjectID fields in
          # `mongo.objectIdFields`, and it has no default: the destination
          # refuses to open until it is set. `hexStrings` converts every
          # 24-character hex string, in any field, to an ObjectID (what earlier
          # versions did to every record). `none` keeps every string a string.
          # Records from the MongoDB source list their ObjectID fields, and then
          # only those fields are converted whatever this says.
          # Type: string
          # Required: no
          objectIdCoercion: ""
          # UpdateMode is how an update record is applied, and it has no
          # default: the destination refuses to open until it is set. `replace`
          # writes the record's document over the stored one, so every field the
          # record does not carry is deleted. `merge` sets only the fields the
          # record carries and keeps the others. Either way the document is
          # created if it is missing. Choose `replace` when records carry whole
          # documents (the MongoDB source's do) and `merge` when they carry only
          # the changed fields.
          # Type: string
          # Required: no
          updateMode: ""
          # URI is the connection string. The URI can contain host names,
          # IPv4/IPv6 literals, or an SRV record.
          # Type: string
          # Required: no
          uri: "mongodb://localhost:27017"
          # Maximum delay before an incomplete batch is written to the
          # destination.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0"
          # Maximum size of batch before it gets written to the destination.
          # Type: int
          # Required: no
          sdk.batch.size: "0"
          # Allow bursts of at most X records (0 or less means that bursts are
          # not limited). Only takes effect if a rate limit per second is set.
          # Note that if `sdk.batch.size` is bigger than `sdk.rate.burst`, the
          # effective batch size will be equal to `sdk.rate.burst`.
          # Type: int
          # Required: no
          sdk.rate.burst: "0"
          # Maximum number of records written per second (0 means no rate
          # limit).
          # Type: float
          # Required: no
          sdk.rate.perSecond: "0"
          # The format of the output record. See the Conduit documentation for a
          # full list of supported formats
          # (https://conduitdata.io/docs/using/connectors/configuration-parameters/output-format).
          # Type: string
          # Required: no
          sdk.record.format: "opencdc/json"
          # Options to configure the chosen output record format. Options are
          # normally key=value pairs separated with comma (e.g.
          # opt1=val2,opt2=val2), except for the `template` record format, where
          # options are a Go template.
          # Type: string
          # Required: no
          sdk.record.format.options: ""
          # Whether to extract and decode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # Whether to extract and decode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
```
<!-- /readmegen:destination.parameters.yaml -->

### Module path

From the first release after 2026-12-09 the Go module is `github.com/conduitio/conduit-connector-mongo`
(it was `github.com/conduitio-labs/conduit-connector-mongo`). Running the connector in a Conduit pipeline is
not affected. Code that imports its packages must change the import path.

### How to build it

Run `make build`.

### Development

Run `make install-tools` to install all the required tools.

Run `make test` to run all the units and `make test-integration` to run all the
integration tests, which require Docker to be installed and running. The command
will handle starting and stopping docker container for you.

![scarf pixel](https://static.scarf.sh/a.png?x-pxid=528a9760-d573-4524-8f65-74a5e4d402e8)
