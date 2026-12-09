# Certification audit against the catalog bar

Audited 2026-12-09 at `c2a6bae` (main), against real servers: `mongo:7.0` and `mongo:8.0` single-node replica sets
(`rs.initiate`), and a 3-node `mongo:7.0` replica set on a docker network for the stepdown and kill cases. The bar is
the one in Conduit's v0.23 catalog plan and "certify Snowflake and ClickHouse": current SDK, acceptance suite v2
against the real system in CI, an external-state catalogue with one named test per case, a kill -9 test, a benchi
baseline, documented delivery semantics, and the rules in Conduit's `CLAUDE.md` (no loss, fail closed, coded errors,
no silent coercion).

## Result of the audit run

- Baseline `go test ./...` with `CONNECTION_URI` set (suite v1, SDK v0.14.1, Go 1.24.2): all packages pass on 7.0 and
  8.0.
- Trial migration (Go 1.26, SDK v0.18.2, commons v0.14.0 build without code changes) and `sdk.AcceptanceTestV2`
  (revision 2.1.0, 34 cases): 8 cases fail, DST-01, DST-02, DST-03, DST-04, DST-09, DST-10, DST-11 and SRC-08. DST-04
  (crash replay) fails on `E11000 duplicate key` from the destination's `InsertOne` (D-2 below). DST-10 and SRC-08 fail
  on leaked driver goroutines after the context is cancelled (B-2). DST-01 to DST-03 report positions acked more than
  once; the test driver generates records with an empty position (B-3).
- Probes were written as Go tests against `iterator.NewCombined` and `writer.Writer` and run on 7.0 (the CDC cases
  were also checked on 8.0 where noted). Each row below says what was observed.

## What already meets the bar

- Ack: `Source.Ack` only logs. The resume token travels in the record position and Conduit persists it, so nothing is
  acknowledged upstream (invariant 1). MongoDB change streams have no consumer-side ack.
- Resume after a crash: a position carrying a resume token resumes with `resumeAfter` and delivers the writes made
  while the source was down (`TestP4/plainresume`: 1 of 1). A position without a token is refused
  (`ErrResumeTokenMissing`, the existing guard).
- Snapshot to stream handoff: the change stream is opened before the snapshot and its token is stored in every
  snapshot position, so there is no gap. With 2000 documents and a writer inserting about 2500 more during the
  snapshot (batch size 100) every one of 4506 keys was delivered exactly once (`P6`). Updates and deletes that happen
  during the snapshot are replayed from the stream (at-least-once, not exactly-once).
- Ordering: one change stream per collection, events in oplog order, so order is preserved per document key.
- Transactions: a committed multi-document transaction delivers its three events in order; an aborted one delivers
  nothing (`P7`).
- Failover: two forced `replSetStepDown` calls under a writer (328 inserts) delivered 328 of 328, no duplicates (`P10`).
  The driver resumes the stream from its last token. A hard kill of the primary was attempted twice and the harness
  killed a secondary both times, so it is not claimed; the stepdown path exercises the same driver resume.
- `ChangeStreamHistoryLost`: a token older than the oplog (oplog max 4.2 GB, rolled by about 8.5 GB of writes) fails
  `Open` with `(ChangeStreamHistoryLost) ... the resume point may no longer be in the oplog`. It does not skip. The
  error has no stable code (S-3).
- Destination `Write` returns `n < len(records)` with `[0,n)` written, and a failed write is reported, not swallowed.

## Gaps

Severity: LOSS = a record is acked and not delivered, or the target silently diverges; LIVE = the pipeline hangs or
stops without a code (no loss); BAR = a certification item that is missing.

### Source

| ID | Gap | Class | Fix |
| --- | --- | --- | --- |
| S-1 | The change stream `$match` allows only `insert`, `update`, `delete`. A `replace` event (`replaceOne`, `findOneAndReplace`, a driver `save`) is dropped. Probe: insert, update, replace, update, delete on one document delivered 4 records; the replace is absent. After a replace the target keeps the old document. | LOSS | #213 |
| S-2 | `drop`, `rename`, `dropDatabase` and `invalidate` are filtered out by the same `$match`. The server closes the cursor after `invalidate`; the source sees an empty read and no error. Probe (drop, rename, dropDatabase, then recreate and insert): 0 records and no error for 4 s, and for ever after. Resuming with a token from before the drop replays the drop, the invalidate and stalls the same way (`P4`: 0 of 1 for droprecreate, dropdb and renameaway). The pipeline looks healthy and delivers nothing. | LIVE, hides loss | #213 (coded error `mongo.stream.invalidated`) |
| S-3 | `ChangeStreamHistoryLost` and the other resume failures are wrapped as `init cdc iterator: create change stream: ...` with no stable code, no config path and no suggested fix. | BAR (errors are API) | #213 (`mongo.resume.history_lost`) |
| S-4 | `updateLookup` returns the document as of the lookup, not as of the event, and `null` when the document is already deleted. The record then has `After` = a typed nil `StructuredData` (serialises as `null`), and a mongo destination fails on it (`Modifiers operate on fields but we found type null`). Probe: insert, two updates, delete in quick succession gave three updates with `after=null`. What an update record means is not documented anywhere. | LIVE, semantic | #213 (plain nil `After`, marker metadata, documented meaning) |
| S-5 | Snapshot pagination uses `{orderingField: {$gt: lastValue}}`. With an `orderingField` that is not unique, every document that shares the value of the last row of a batch is skipped. Probe: 50 documents, 5 groups of 10, `orderingField=grp`, batch 7: 35 of 50 delivered. | LOSS | #214 |
| S-6 | The snapshot range filter `{$gte/$lte}` never matches a document whose `orderingField` is missing, null or of another BSON type than the maximum. Those documents are not snapshotted and nothing says so. Applies to `_id` too in a collection with mixed `_id` types. Confirmed by the snapshot PR's tests (missing, null, another type). | LOSS | #214 (fail closed at open, coded error) |
| S-7 | The snapshot position stored `element`, `elementId` and `maxElement` as plain JSON, which loses the BSON type. A reviewer measured, after a resume: dates, Decimal128 and Timestamp 10 of 40 delivered; a real 24-hex string `_id` 0 of 40 on a fresh snapshot (the codec turns the string into an ObjectID in the filter); an int64 above 2^53 39 of 40; NaN skipped. | LOSS | #214: position version 2 holds typed BSON values; version 1 positions are resolved against the collection or refused with `mongo.position.ambiguous`; NaN and mixed types are refused; tests for each case, shown to fail on the previous code |
| S-8 | Azure CosmosDB fallback: when the server rejects the change stream pipeline, the source falls back to polling for new documents with `snapshot`-style reads. It sees inserts above the last one it read: updates and deletes are never delivered, a late insert (not above the last one read) is missed (a reviewer's probe missed 1 of 3), and the source says nothing. | LOSS | #217 (fail closed unless `polling.acceptMissedUpdatesDeletesAndLateInserts` is set) |
| S-9 | Pre and post images (`changeStreamPreAndPostImages`, `fullDocumentBeforeChange`) are not used. `Before` is always nil, for updates and deletes. A delete carries only the key. | BAR (documented contract) | documented; feature, not a loss |
| S-10 | Sharded clusters: change streams on `mongos` return `documentKey` with the shard key, and the connector uses `documentKey` as the record key, so a sharded collection works in principle. Not tested here (no sharded cluster available in this audit). | BAR | documented as untested |
| S-11 | No external-state tests, no kill -9 test, no benchi configuration. The integration tests before this work were `source/source_integration_test.go` (7 cases, mongo 5). | BAR | external-state tests in #213; kill -9 test in #219; benchi not started |

### Destination

| ID | Gap | Class | Fix |
| --- | --- | --- | --- |
| D-1 | `update` is `UpdateOne({key}, {$set: after})` with no upsert. When the document is missing at the target (the create was never applied, the target was restored, a consumer started from a later position) the update matches 0 documents and the write reports success. Probe: update of a missing document, no error, 0 documents. | LOSS | #215 |
| D-2 | `create` and `snapshot` are `InsertOne`. A replay after a crash redelivers the record and the target answers `E11000 duplicate key`, so a pipeline cannot recover from a crash without manual cleanup (this is DST-04). Probe: redelivered create fails. | LIVE (breaks at-least-once recovery) | #215 (upsert by key) |
| D-3 | `$set` never removes a field. A source `$unset` or `replace` that drops a field leaves the field at the target. Probe: update with `a` only left `b` and `gone` in place. The target diverges silently. | LOSS (silent divergence) | #215 (replace the document; `updateMode: merge` keeps the old behavior) |
| D-4 | A number can change on its way: the payload is a JSON object that becomes `float64` at the destination, and Conduit sends structured data between plugin and engine as a protobuf `Struct`, whose numbers are doubles. An int64 above 2^53 is rounded (9007199254740993 becomes 9007199254740992) with no error. This is a silent change of a record, so it is a loss-class gap (invariant 6). | LOSS (silent change) | #214: the source refuses a document that holds an int64 beyond 2^53 with `mongo.record.number_not_representable` unless `acceptInt64RoundedToDouble` is set. #215: the destination decodes integers exactly (int64) and refuses an integer beyond int64 with `mongo.destination.number_not_representable` |
| D-5 | An update with a null payload (see S-4) is sent to the server as `{$set: null}` and fails. | LIVE | #215 |
| D-6 | No write concern is set. The server default is `w: majority` on these servers (`getDefaultRWConcern`), but an admin can change it and a URI can set `w=1`. A write acknowledged at `w: 1` can be rolled back after a failover. | BAR | #215 (majority unless the URI sets one) |
| D-7 | Writes are one round trip per record. Throughput only; no benchi baseline exists yet (S-11). | BAR | not a loss |
| D-8 | The README said a record is written to the collection named in its `opencdc.collection` metadata. The code never did that: every record goes to the configured `collection`. A pipeline that relied on the README would put several collections into one, silently. | LOSS (silent misrouting, documentation) | #215 corrects the documentation. Routing by metadata would redirect mongo-to-mongo copies (the source sets that metadata), so it is not done; a templated `collection` parameter is a separate feature |
| D-9 | The record format cannot tell an ObjectID from a string: the source decodes ObjectIDs to hex strings and the destination converts any 24-character hex string, in any field, to an ObjectID. A string field that looks like an ObjectID is rewritten as one. | LOSS (silent coercion, invariant 6) | **Not fixed.** Needs DeVaris's decision (open decision 1): both options are breaking |

### Both

| ID | Gap | Class | Fix |
| --- | --- | --- | --- |
| B-1 | `Source.Open` and `Destination.Open` require `listDatabases` and `listCollections`, and refuse a missing collection. A user limited to one collection with `find` and `changeStream` actions can read but cannot open. Not a loss. | BAR | noted |
| B-2 | `Teardown` calls `client.Disconnect(ctx)` with the (possibly cancelled) pipeline context, so the pool is not closed and its goroutines leak (SRC-08, DST-10). | BAR | acceptance PR (#218) |
| B-3 | `acceptance_test.go` calls `sdk.AcceptanceTest` (suite v1) and its driver generates records with no position. | BAR | acceptance PR (#218) |
| B-4 | Go 1.24.2, SDK v0.14.1, commons v0.6.0, `mongo:5` (end of life) in `test/compose.yaml`; CI does not test 7.0 or 8.0. | BAR | acceptance PR (#218) |
| B-5 | Module path, goreleaser, README links and CODEOWNERS still say `conduitio-labs`. | BAR | #216 (decided 2026-12-09) |
| B-6 | README has no delivery-semantics section and no error-code table. | BAR | each fix PR documents its part |

## Not done

- benchi configuration and a recorded run (D-7, S-11).
- A hard kill of a replica set primary, a sharded cluster (S-10) and a real CosmosDB (S-8) were not exercised.
- A destination kill -9 test (the source one is #219): the acceptance suite's crash cases (DST-04, DST-05) abort the plugin and replay, and pass; there is no `SIGKILL` of a destination process.
- Pre and post images (S-9): not implemented, documented in the README as "`Before` is always empty".

## What the tests cover

- #214: cursor types through a position (date, Decimal128, Timestamp, string, double, int32, int64, a real 24-hex string `_id`), each read 15 records, resumed, expecting 40 of 40 once each, at batch sizes 7 and 100; int64 beyond 2^53 refused by default and exact when accepted; NaN refused; v1 positions upgraded or refused. Run against the previous code, the date, Decimal128, Timestamp and hex-`_id` cases fail (15 of 40 after the resume; 0 on a fresh start).
- #219: six SIGKILLs of the source in a child process: two in the snapshot, four in the stream after documents were written while it was down. From the fourth kill the position it resumes from is a stream position whose token has advanced (the test fails if it is not). A mutant that ignores the stream resume token fails the test.

## Open decisions for DeVaris

1. **ObjectID and string identity in the record (not S-7, which is fixed).** The source decodes every ObjectID to its hex
   string, and the destination turns every string that is 24 hex characters into an ObjectID, in any field. A genuine
   string field that looks like an ObjectID is rewritten as an ObjectID (invariant 6). This is not fixed here: either
   choice is a breaking change to the record format (tag ObjectIDs in the record) or to the destination (convert only
   `_id` and key fields). It is a loss-class gap under the rules and needs your decision, not a deferral by me.
2. **`updateMode` has no default (#215).** The destination refuses to open until it is set; a default can be chosen later.
3. **CosmosDB (S-8, #217).** Fail closed by default with the opt-in `polling.acceptMissedUpdatesDeletesAndLateInserts` changes behavior for any CosmosDB user who
   relies on insert-only polling today. No CosmosDB was available to verify the premise that the error string identifies it.

## Premises and how they were checked

- "`replace` is dropped": `TestP1Ops` against `mongo:7.0`, output above.
- "the stream stalls after drop, rename, dropDatabase": `TestP3Invalidate`, 3 subtests, `mongo:7.0`.
- "history lost fails Open": `TestP5OplogRollover`, oplog `maxSize=4422671360`, 2128 writes of 4 MB.
- "destination gaps": `TestD1Writer` against `mongo:7.0`, `getDefaultRWConcern` returned `w: majority`.
- "failover": `TestP10Failover` on a 3-node set, two `replSetStepDown` under write load.
