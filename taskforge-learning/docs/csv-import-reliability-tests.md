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

The checkpoint counts successfully processed valid records. Invalid rows are persisted separately in `ImportError` and are not included in the valid-record checkpoint.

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

**Memory limitation:** The worker currently parses the CSV into in-memory `validRecords` and `invalidRecords` arrays before persisting records in batches. Therefore, the batch size of 500 limits the size of each database write, but does not establish bounded memory usage during CSV parsing. The 250,000-record test demonstrates that this particular workload completes in the tested environment; it does not prove that arbitrarily large files can be processed with constant memory.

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

A record count verifies the number of documents associated with the import. It does not, by itself, prove that every individual document contains the correct values or that the exact expected set of IDs was persisted. The distinct-ID assertion in Test E provides an additional check for that recovery scenario.

### Test D — Retry After a Persisted Batch

**Purpose:** Verify retry behavior when a worker encounters an error after successfully persisting a batch.

**Execution:**
1. Submit a CSV import containing 1,002 valid records.
2. Allow the worker to persist its first batch of 500 records.
3. Inject a test-only failure after the first batch's database write succeeds but before the checkpoint is advanced.
4. BullMQ detects the processing failure and retries the job.
5. On retry, the worker starts from the unchanged checkpoint and processes the first batch again.
6. Idempotent persistence prevents the repeated records from creating duplicates. The worker then processes the remaining records.

**Verified result:**
- Attempts: `2`.
- Job status: `COMPLETED`.
- Checkpoint: `1002`.
- Imported records: `1002`.
- Duplicate records: `0`.
- Import errors: `0`.

This verifies that retrying after a database write succeeds but before checkpoint advancement does not create duplicate records.

The test is important because database persistence and checkpoint advancement are separate operations. A successful database write does not guarantee that the checkpoint has already been updated.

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

The test's stalled-job recovery scenario is distinct from an ordinary processor exception and its configured retry policy. The observed attempt count is specific to this test's BullMQ configuration and recovery path; it should not be interpreted as a universal rule that every stalled recovery increments attempts in exactly the same way under every configuration.

### Test F — Graceful Worker Shutdown

**Purpose:** Verify that the production worker process can handle an operating-system termination signal without abandoning an active import.

Unlike Test E, this test does not simulate an abrupt crash. It sends an actual `SIGTERM` signal to the production worker runner.

**Execution:**
1. Start `src/worker/workerRunner.js` as a child process.
2. Wait until the worker reports that it is ready.
3. Submit a CSV import containing 1,002 valid records.
4. Wait until the first batch of 500 records has been persisted.
5. Send `SIGTERM` to the worker process.
6. The worker runner receives the operating-system signal and initiates graceful shutdown.
7. `worker.close()` stops the worker from fetching new jobs and waits for the active job to finish.
8. After the active job finishes, the worker runner closes the Redis and MongoDB connections.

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

This verifies that the worker can finish its active job before shutting down its resources. The attempt count remains `1` because the active job completes during graceful shutdown and does not need to be recovered or retried.

**Scope:** This test verifies SIGTERM while a job is actively processing. It does not, by itself, verify every shutdown edge case, such as a signal during startup, repeated termination signals, or shutdown when Redis or MongoDB is unavailable.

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

This reduces the number of database operations while allowing the worker to process and persist records incrementally.

However, database batching does not currently make CSV parsing memory-bounded because the worker retains parsed records in memory before persistence.

### Checkpointing

The worker tracks successfully persisted valid records through the Job's checkpoint field.

The checkpoint allows a retried job to resume from its last recorded progress rather than blindly repeating the entire import.

Checkpoint advancement and database persistence are separate operations. A crash can occur after records have been persisted but before the checkpoint is updated. This is why idempotent writes are required.

### Idempotent persistence

MongoDB upserts use the compound identity:

`{ jobId, id }`

This ensures that processing the same record again for the same import job updates the existing document instead of creating another one.

This is particularly important because BullMQ provides at-least-once processing behavior in recovery scenarios. Exactly-once execution is not guaranteed.

### Retry and stalled-job recovery

Two different failure scenarios are tested:

- **Ordinary processing failure:** BullMQ retries a job after the processor throws an error, subject to its retry configuration.
- **Unexpected process termination:** BullMQ can detect a stalled job and recover it when another worker is available.

These are separate mechanisms and are covered independently by Tests D and E.

### Graceful shutdown

The worker runner handles `SIGTERM` and `SIGINT` signals.

During graceful shutdown, it closes the BullMQ worker before closing the shared Redis connection and MongoDB connection.

The worker's `close()` operation stops it from fetching new jobs and waits for active jobs to finish. This allows active jobs to complete before the worker process shuts down its resources.

## 4. What These Tests Establish

The integration tests provide evidence for the following behaviors:

| Property | Evidence | Scope |
|---|---|---|
| Data persistence | Tests A, B, C | Expected record counts and Job state are persisted in MongoDB. |
| Compact Job metadata | Test B | The tested large import does not cause the Job document to grow with the imported record collection. |
| Idempotent writes | Test D | Reprocessing an already-persisted batch does not create duplicate records for the tested identity. |
| Retry behavior | Test D | A processor error after a successful database write can be recovered through retry. |
| Stalled-job recovery | Test E | Another worker can recover a job after the original worker is forcibly terminated. |
| Graceful shutdown | Test F | An active job can finish after the worker receives SIGTERM. |

### Delivery semantics

The implementation should be understood as an at-least-once processing system.

A job may execute more than once, particularly after a worker crashes or loses its lock. Idempotent database writes protect against duplicate persistence for the same `{ jobId, id }` identity.

These tests do not establish exactly-once execution or guarantee recovery from every possible failure scenario.

## 5. Checkpointing vs. Database Persistence

Database persistence and checkpoint advancement are separate operations.

Consider a batch containing 500 records:

1. The worker writes all 500 records to MongoDB.
2. The database write succeeds.
3. The worker crashes before updating the checkpoint.
4. The checkpoint still indicates that zero valid records have been checkpointed.
5. On recovery, the worker processes the same 500 records again.

This creates a situation where records are persisted but the checkpoint does not reflect that persistence.

TaskForge handles this through idempotent upserts using `{ jobId, id }`.

The retry can safely process the same records without creating duplicate documents.

**Important:** A checkpoint is a record of acknowledged processing progress. It is not, by itself, proof that all preceding records exist in the database.

## 6. Test Results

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

## 7. Known Limitations and Untested Scenarios

Passing these integration tests does not establish complete production readiness.

The following scenarios still require dedicated testing:

| Priority | Proposed test | What it would establish |
|---|---|---|
| High | Two workers competing for jobs | Correct job distribution and isolation |
| High | Multiple queued jobs when SIGTERM is received | Shutdown behavior when additional work is waiting |
| High | Redis unavailable during processing | Failure handling and recovery behavior |
| High | MongoDB unavailable during persistence | Database failure handling |
| Medium | SIGTERM during worker startup | Startup and shutdown race handling |
| Medium | Repeated SIGTERM | Behavior when shutdown is requested more than once |
| Medium | Large CSV memory measurement | Actual worker memory consumption |
| Medium | Missing or corrupted CSV file | Input failure handling |

Additional limitations:

- **Bounded memory:** The current worker parses the CSV into in-memory arrays. The 250,000-record test does not prove bounded memory usage for arbitrarily large files.
- **Concurrent imports:** Concurrent imports involving the same record identifiers or shared resources have not been fully tested.
- **Sustained load:** Production-scale performance under sustained load has not been established.
- **Shutdown failures:** Failure of `worker.close()` or connection cleanup has not been comprehensively tested.
- **External service outages:** Recovery behavior when Redis or MongoDB becomes unavailable requires dedicated tests.

The tests also do not establish exactly-once execution. The current reliability strategy is at-least-once job execution combined with idempotent persistence.

## 8. Running the Integration Suite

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

---

**Summary:** The integration suite verifies the current CSV import implementation across normal execution, large workloads, persistence checks, retries, worker crashes, BullMQ stalled-job recovery, and graceful shutdown. Further hardening and broader failure testing are still required before claiming production readiness.
