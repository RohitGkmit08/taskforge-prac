# CSV Import Reliability Tests

TaskForge includes an integration test suite covering CSV import correctness, large workloads, MongoDB persistence, retry behavior, idempotency, BullMQ stalled-job recovery, and graceful worker shutdown.

The purpose of these tests is to verify that the CSV import pipeline behaves correctly not only during normal execution, but also when processing fails or a worker process terminates unexpectedly.

## 1. Test Environment

Integration tests use isolated local services:

| Component | Configuration |
|---|---|
| MongoDB host | `127.0.0.1:27099` |
| MongoDB database | `taskforge_bson_fix_test` |
| Redis host | `127.0.0.1` |
| Redis port | `6399` |

The tests use separate MongoDB and Redis instances to avoid modifying development data.

The integration suite exercises the actual application components:

- BullMQ queue and Redis connection.
- Production CSV import worker.
- MongoDB `Job` model.
- `ImportedRecord` model.
- `ImportError` model.
- Checkpoint and retry mechanisms.

Test-specific fault injection and process coordination are kept in test files and helper processes rather than being added to the production CSV processing logic.

## 2. Integration Test Coverage

| Test | Scenario | Expected behavior |
|---|---|---|
| A | Small CSV with valid and invalid records | Valid records imported; invalid records persisted separately |
| B | Import 250,000 valid records | All records persisted successfully |
| C | BSON document size verification | Job document remains small |
| D | Failure after first batch is persisted | BullMQ retries the job without creating duplicate records |
| E | Worker process killed during processing | BullMQ detects the stalled job and another worker recovers it |
| F | SIGTERM received during active processing | Worker finishes the active job, closes connections, and exits cleanly |

### Test A — Basic CSV Import

**Purpose:** Verify the complete CSV import flow using a small input file containing both valid and invalid records.

**Input:**
- 4 data rows.
- 2 valid records.
- 2 invalid records.

**Execution:**
1. Create a MongoDB Job document.
2. Add the corresponding job to the BullMQ queue.
3. Worker reads and parses the CSV.
4. Valid records are persisted in `ImportedRecord`.
5. Invalid records and their validation errors are persisted in `ImportError`.
6. Job status and result are finalized.

**Verified result:**
- Job status: `COMPLETED`.
- Progress: `100`.
- Checkpoint: `2`.
- Imported records: `2`.
- Invalid records: `2`.

### Test B — Large CSV Import and BSON Regression

**Purpose:** Verify that importing a large CSV does not cause the MongoDB Job document to exceed the BSON document-size limit.

**Input:**
- 250,000 valid CSV records.

**Execution:**
1. Generate a temporary CSV containing 250,000 records.
2. Submit the import job.
3. Worker processes and persists records in batches.
4. Re-fetch the completed Job document from MongoDB.
5. Measure its BSON size using MongoDB's BSON serializer.

**Verified result:**
- Job status: `COMPLETED`.
- Checkpoint: `250000`.
- Imported records: `250000`.
- BSON document size: `288 bytes`.
- No large record arrays are stored inside the Job result.

The test verifies that the Job document stores a compact summary rather than accumulating every imported record inside a single MongoDB document.

**Important:** MongoDB's BSON document-size limit is 16 MiB. The 1 KiB threshold used in this particular regression test is an application-specific assertion, not MongoDB's actual limit.

### Test C — Persistence Verification

**Purpose:** Ensure that successful worker execution corresponds to the expected persisted MongoDB state.

The test re-fetches Job documents from MongoDB rather than relying exclusively on in-memory objects or BullMQ completion events.

It verifies:
- Final Job status.
- Progress and checkpoint values.
- Import result summary.
- Number of persisted records.
- Absence of large `records` and `errors` arrays inside the Job result.

This helps detect cases where a worker reports completion but the expected application data was not persisted correctly.

### Test D — Retry After a Persisted Batch

**Purpose:** Verify retry behavior when a worker encounters an error after successfully persisting a batch.

**Execution:**
1. Submit a CSV import containing 1,002 valid records.
2. Allow the worker to persist its first batch.
3. Inject a test-only failure after the first batch's database write succeeds.
4. BullMQ detects the processing failure and retries the job.
5. The worker resumes processing using the checkpoint and idempotent persistence logic.

**Verified result:**
- Attempts: `2`.
- Job status: `COMPLETED`.
- Checkpoint: `1002`.
- Imported records: `1002`.
- Duplicate records: `0`.
- Import errors: `0`.

This verifies that retrying after a partially completed import does not create duplicate records.

### Test E — Worker Crash and BullMQ Stalled-Job Recovery

**Purpose:** Verify recovery when a worker process terminates unexpectedly and cannot execute its normal error-handling or cleanup logic.

This test uses an actual child worker process.

**Execution:**
1. Start Worker A in a separate Node.js process.
2. Submit a CSV import containing 1,002 valid records.
3. Allow Worker A to persist its first batch of 500 records.
4. Terminate Worker A using `SIGKILL`.
5. Start Worker B.
6. BullMQ detects that the job has become stalled after the worker's lock is no longer renewed.
7. Worker B recovers and processes the job.

**Verified result:**
- BullMQ `stalled` event observed.
- Final Job status: `COMPLETED`.
- Attempts: `2`.
- Checkpoint: `1002`.
- Imported records: `1002`.
- Distinct record IDs: `1002`.
- Duplicate records: `0`.

This test demonstrates an important distributed-processing property: a worker can execute part of a job, crash, and have the job processed again by another worker.

It also verifies why idempotent database writes are necessary when using BullMQ's recovery mechanisms.

### Test F — Graceful Worker Shutdown

**Purpose:** Verify that the production worker process can handle an operating-system termination signal without abandoning an active import.

Unlike Test E, this test does not simulate an abrupt crash. It sends an actual `SIGTERM` signal to the production worker runner.

**Execution:**
1. Start `src/worker/workerRunner.js` as a child process.
2. Wait until the worker reports that it is ready.
3. Submit a CSV import containing 1,002 valid records.
4. Wait until the first batch of 500 records has been persisted.
5. Send `SIGTERM` to the worker process.
6. The worker begins graceful shutdown and stops accepting new jobs.
7. BullMQ waits for the active job to finish.
8. The worker closes, followed by Redis and MongoDB connections.

**Verified result:**
- SIGTERM received.
- Active import completed successfully.
- Job status: `COMPLETED`.
- Progress: `100`.
- Checkpoint: `1002`.
- Attempts: `1`.
- Imported records: `1002`.
- Distinct record IDs: `1002`.
- Child process exit code: `0`.
- Termination signal: `null`.

This verifies that the worker can finish its active job before shutting down its resources.

## 3. Important Reliability Behaviors

The integration suite verifies several important properties of the CSV import pipeline.

### Invalid-row isolation

Invalid CSV rows do not cause the entire import to fail.

The selected policy is `SKIP`:
- Valid rows continue through the import pipeline.
- Invalid rows are persisted separately in `ImportError`.
- The final Job result reports valid and invalid record counts.

### Batch persistence

Valid records are persisted in batches of 500 rather than being written individually.

This reduces the number of database operations while allowing the worker to process large imports incrementally.

### Checkpointing

The worker tracks successfully persisted records through the Job's checkpoint field.

The checkpoint allows a retried job to resume from its last recorded progress rather than blindly repeating the entire import.

### Idempotent persistence

MongoDB upserts use the compound identity:

`{ jobId, id }`

This ensures that processing the same record again for the same import job updates the existing document instead of creating another one.

This is particularly important because BullMQ provides at-least-once processing behavior in recovery scenarios. Exactly-once execution is not guaranteed.

### Retry and stalled-job recovery

Two different failure scenarios are tested:

- **Ordinary processing failure:** BullMQ retries a job after the processor throws an error.
- **Unexpected process termination:** BullMQ can detect a stalled job and recover it when another worker is available.

These are separate mechanisms and are covered independently by Tests D and E.

### Graceful shutdown

The worker runner handles `SIGTERM` and `SIGINT` signals.

During graceful shutdown, it closes the BullMQ worker before closing the shared Redis connection and MongoDB connection.

This allows active jobs to finish before the worker process exits.

## 4. Test Results

All six integration tests passed in the latest reported local test run.

| Test | Result |
|---|---|
| A — Basic CSV import | PASS |
| B — 250,000-record import | PASS |
| C — BSON and persistence verification | PASS |
| D — Retry after persisted batch | PASS |
| E — Worker crash and stalled recovery | PASS |
| F — Graceful SIGTERM shutdown | PASS |

**Latest large-import benchmark:**
- Records imported: `250,000`.
- Execution time: approximately `8.2 seconds`.
- Persisted Job BSON size: `288 bytes`.

**Latest full integration suite:**
- Exit code: `0`.
- Duration: approximately `1 minute 11 seconds`.
- Test MongoDB and Redis daemons shut down.
- Temporary test directories cleaned up.

These results describe one tested local environment and are not production performance benchmarks.

## 5. Known Limitations and Untested Scenarios

Passing these integration tests does not establish complete production readiness.

The following scenarios still require dedicated testing:

- Bounded memory usage for arbitrarily large CSV files. The current worker parses the CSV into in-memory arrays, so the 250,000-record test does not prove bounded memory consumption.
- Graceful shutdown while MongoDB or Redis is still initializing.
- Graceful shutdown when Redis or MongoDB becomes unavailable.
- Failure of `worker.close()` while a job is active.
- Concurrent imports involving the same record identifiers or shared resources.
- Multiple queued jobs when shutdown begins.
- Production-scale performance under sustained load.
- Recovery from corrupted, missing, or inaccessible input files.

The tests also do not establish exactly-once execution. The current reliability strategy is at-least-once job execution combined with idempotent persistence.

## 6. Running the Integration Suite

The integration suite requires local MongoDB and Redis instances using the isolated test configuration.

Start MongoDB:

```bash
mongod --port 27099 --dbpath /tmp/tf-test-mongo --bind_ip 127.0.0.1
```

Start Redis:

```bash
redis-server --port 6399 --bind 127.0.0.1 --save "" --appendonly no
```

Run the integration suite from the project root:

```bash
node test/test-bson-fix.integration.js
```

The test suite performs its own test-data cleanup and closes its connections. The MongoDB and Redis test daemons should also be stopped after the run.

**The integration suite verifies the current CSV import implementation across normal execution, large workloads, retries, worker crashes, stalled-job recovery, and graceful shutdown. Further hardening and broader failure testing are still required before claiming production readiness.**
