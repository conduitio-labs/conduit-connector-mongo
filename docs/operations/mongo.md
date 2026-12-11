# MongoDB connector: error codes and what to do

One entry per `mongo.*` code. Each says what you see, how to confirm the cause, and what to do. The code is in the
pipeline's status error and in the connector's log line. The README's "Error codes" tables are the short form.

Two procedures are referred to throughout and are not repeated here:

- **Starting with no position:** README, "Starting with no position". It takes a new snapshot, so records already
  delivered are delivered again.
- **Recovering from a bad position:** `docs/releases/v0.4.0.md`, "Recovering from a bad position". A new snapshot does
  not remove documents deleted at the source while the pipeline was down, and with `updateMode: merge` it does not
  remove fields the source dropped, so it also says how to empty the destination first.

Do not roll back to v0.3.1 to get out of any of these: see `docs/releases/v0.4.0.md`, "Do not roll back".

## Source: the change stream

### `mongo.stream.invalidated`

- **Symptom.** The source stops after delivering everything before the event; the pipeline is degraded.
- **Diagnosis.** The collection was dropped or renamed, or its database was dropped (`drop`, `rename`, `dropDatabase`,
  `invalidate` events). Check the server's oplog or the application's migration log for the drop or rename.
- **Remediation.** Recreate the collection, then start the source with no position to read it from a new snapshot.
  If the collection was dropped on purpose, empty the destination too (see "Recovering from a bad position").

### `mongo.stream.closed`

- **Symptom.** The source stops; the server closed the change stream cursor and no event says why.
- **Diagnosis.** Look at the server log for a failover, a stepdown or a killed cursor at that time.
- **Remediation.** Restart the pipeline; it resumes from the last acknowledged position. If it repeats, start the
  source with no position.

### `mongo.resume.history_lost`

- **Symptom.** The source stops when it resumes from the saved position.
- **Diagnosis.** The resume token in the position is older than the oldest entry in the oplog, so changes after the
  last delivered record are gone. Compare the oplog window (`rs.printReplicationInfo()`) with how long the pipeline
  was stopped.
- **Remediation.** Follow "Recovering from a bad position". Size the oplog (`replSetResizeOplog`) for the longest
  outage you accept.

### `mongo.resume.token_invalid`

- **Symptom.** The source stops when it resumes; the server rejected the resume token.
- **Diagnosis.** The collection was recreated, or the position was written against another deployment (a restored
  cluster, or the connection string now points elsewhere).
- **Remediation.** Point the source at the deployment the position came from, or follow "Recovering from a bad
  position".

### `mongo.cdc.unsupported`

- **Symptom.** The source stops; the server rejected the change stream.
- **Diagnosis.** The server does not support change streams (Azure CosmosDB for MongoDB).
- **Remediation.** Use a server with change streams. To keep a polling fallback anyway, set
  `polling.acceptMissedUpdatesDeletesAndLateInserts: true`: it never sees an update or a delete, and misses an insert
  that is not above the last one it read.

## Source: snapshot and positions

### `mongo.snapshot.ordering_field_unusable`

- **Symptom.** The snapshot does not start. Checked once, when a snapshot starts.
- **Diagnosis.** Some documents have no value in `orderingField`, have a null, or have a value of another type than
  the largest one, so the snapshot would skip them. Count them with a query on that field (`$exists: false`, `null`,
  and `$type`).
- **Remediation.** Use a field every document has, with one type (the default `_id`), or add the value.

### `mongo.position.ambiguous`

- **Symptom.** The source stops while resuming from a position that v0.3.1 wrote.
- **Diagnosis.** The position was written by v0.3.1, which kept the snapshot cursor as plain JSON and lost its BSON
  type, and the collection cannot say which type it had (the document was deleted, or a number had been rounded).
- **Remediation.** Follow "Recovering from a bad position".

### `mongo.record.number_not_representable`

- **Symptom.** A record fails on the source.
- **Diagnosis.** A document holds an int64 beyond 2^53. Conduit sends structured data as a protobuf `Struct`, whose
  numbers are doubles, so the value would arrive as a different number. Find the document by the record key in the log.
- **Remediation.** Keep the value below 2^53 or store it as a string. To accept the rounding, set
  `acceptInt64RoundedToDouble`.

## Destination

### `mongo.destination.update_mode_required`

- **Symptom.** The destination refuses to open.
- **Diagnosis.** `updateMode` is not set; it has no default.
- **Remediation.** Set it to `replace` (a record's document overwrites the stored one) or `merge` (only the fields the
  record carries are set). See the README and `docs/releases/v0.4.0.md`, "Before you upgrade".

### `mongo.destination.object_id_coercion_required`

- **Symptom.** The destination refuses to open.
- **Diagnosis.** `objectIdCoercion` is not set; it has no default.
- **Remediation.** Set it to `hexStrings` (convert every 24-character hex string to an ObjectID) or `none` (keep every
  string a string). Records from this version's MongoDB source list their ObjectID fields in `mongo.objectIdFields`
  and ignore the setting. Use `hexStrings` for records from a v0.3.1 source.

### `mongo.destination.object_id_metadata_invalid`

- **Symptom.** A record fails at the destination.
- **Diagnosis.** The record's `mongo.objectIdFields` metadata cannot be read, or has a format version this connector
  does not know. A processor edited it, or a newer source wrote it.
- **Remediation.** Do not edit the entry. Remove it to write the record under `objectIdCoercion`, or upgrade the
  destination.

### `mongo.objectid.path_missing` and `mongo.objectid.value_changed`

- **Symptom.** A record fails at the destination. `path_missing`: a field listed in `mongo.objectIdFields` is not in
  the record. `value_changed`: the field holds a different value than the hex string listed.
- **Diagnosis.** A processor between source and destination renamed, removed or rewrote the field and left
  `mongo.objectIdFields` as it was.
- **Remediation.** Update `mongo.objectIdFields` in the same processor, or remove it. Without the metadata,
  `objectIdCoercion` applies.

### `mongo.destination.key_missing`

- **Symptom.** An update or delete record fails.
- **Diagnosis.** The record has no key and its document has no `_id`, so the destination cannot find the document.
- **Remediation.** Make the source set the key, or add a processor that sets it from `_id`.

### `mongo.destination.empty_payload`

- **Symptom.** A create or update record fails.
- **Diagnosis.** The record has no document. A processor that removes the payload is the usual cause.
- **Remediation.** Fix or drop that processor, or filter such records out.

### `mongo.destination.number_not_representable`

- **Symptom.** A record fails at the destination.
- **Diagnosis.** An integer in the record does not fit an int64.
- **Remediation.** Send it as a string, or keep it within range.

### `mongo.destination.duplicate_key`

- **Symptom.** A record fails again and again; the pipeline does not move past it.
- **Diagnosis.** A unique index other than `_id` rejected the document: another document already holds that value.
  List the collection's unique indexes (`getIndexes()`) and look up the clashing value.
- **Remediation.** Resolve the clash in the data or the index. The record is retried from the same position, so no
  record is skipped.
