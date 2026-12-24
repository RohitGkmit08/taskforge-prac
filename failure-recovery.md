# TaskForge — Failure Recovery, Retry & Concurrent Processing

## 1. Overview

TaskForge uses Node.js, Express, MongoDB, Redis, and BullMQ to process background jobs.

The first implemented workload is CSV import. Since CSV imports can involve thousands of records, the worker processes records in batches and periodically saves progress to MongoDB.

The objective of these experiments was to verify that TaskForge can recover from failures without:
- Losing previously persisted records.
- Inserting duplicate records during retries.
- Restarting the entire import unnecessarily.
- Preventing unrelated jobs from completing.
- Mixing records belonging to different jobs.

These experiments focused on failure recovery, checkpointing, idempotent persistence, and concurrent job execution.

---

## 2. Architecture involved in failure recovery

TaskForge maintains two separate representations of a job.

### Database Job — MongoDB

The MongoDB `Job` document represents the application's understanding of a job.

Relevant fields:

| Field | Purpose |
|---|---|
| `status` | QUEUED, PROCESSING, COMPLETED, FAILED |
| `attempts` | Number of worker processing attempts |
| `progress` | Processing progress percentage |
| `checkpoint` | Number of valid records successfully processed and checkpointed |
| `result` | Final processing result |
| `error` | Last recorded error |
| `payload` | Job input, such as CSV file path |

### Queue Job — BullMQ / Redis

BullMQ manages execution and scheduling.

It handles:
- Waiting jobs.
- Active jobs.
- Failed jobs.
- Retry scheduling.
- Backoff delays.
- Stalled-job detection and recovery.

The queue job contains the MongoDB job ID:

```javascript
{
    jobId: dbJob._id.toString()
}
```

This allows the worker to retrieve the corresponding MongoDB document.

### Processing flow

```text
Client
  |
  v
POST /jobs
  |
  v
Create MongoDB Job
  |
  v
Add BullMQ Queue Job
  |
  v
Redis
  |
  v
Worker receives Queue Job
  |
  v
Fetch MongoDB Job
  |
  v
Read and validate CSV
  |
  v
Create batches
  |
  v
Persist records to MongoDB
  |
  v
Update progress and checkpoint
  |
  v
COMPLETED
```

If processing fails, the worker records the error and throws it again so BullMQ can handle the retry.

---

## 3. Retry configuration

The queue is configured to allow three total processing attempts.

Relevant code from `src/service/jobService.js`:

```javascript
await csvImportQueue.add(
    "csv-import",
    {
        jobId: job._id.toString()
    },
    {
        attempts: 3,
        backoff: {
            type: "fixed",
            delay: 2000
        }
    }
);
```

### Explanation

- `attempts: 3`: BullMQ can process the job up to three times in total.
- `type: "fixed"`: Uses a fixed retry delay.
- `delay: 2000`: Waits two seconds before a retry.

A processing attempt is not the same thing as a successful job completion.

For example:

| Attempt | Outcome |
|---|---|
| 1 | Failed |
| 2 | Failed |
| 3 | Completed |

This is a successful job after two failures.

---

## 4. Checkpointing

Checkpointing allows a worker to resume processing from previously saved progress.

TaskForge uses the `checkpoint` field in its MongoDB Job document.

For the current CSV workload:
- Total valid records: 10,000
- Batch size: 500
- Checkpoint interval: 2,500 valid records

The checkpoint represents the number of valid records successfully processed and checkpointed. It does not represent the physical CSV row number.

### Checkpoint example

| Records processed | Checkpoint |
|---:|---:|
| 500 | 0 |
| 1,000 | 0 |
| 1,500 | 0 |
| 2,000 | 0 |
| 2,500 | 2,500 |
| 3,000 | 2,500 |
| 5,000 | 5,000 |
| 7,500 | 7,500 |
| 10,000 | 10,000 |

The worker saves progress after batches, while the checkpoint advances at the configured checkpoint interval.

### Resuming from a checkpoint

The relevant logic is:

```javascript
const startIndex = dbJob.checkpoint || 0;

const remainingRecords = validRecords.slice(startIndex);
```

Suppose:
- Total records = 10,000
- Checkpoint = 2,500

Then:

```javascript
validRecords.length;       // 10000
startIndex;                // 2500
remainingRecords.length;   // 7500
```

The worker resumes from the 2,501st valid record rather than processing all 10,000 records again.

---

## 5. Idempotent persistence

Checkpointing alone is not sufficient to prevent duplicate records.

Consider this sequence:

1. Worker processes 500 records.
2. MongoDB successfully persists them.
3. Worker crashes before the next checkpoint is saved.
4. The job retries.
5. The worker processes those records again.

Without idempotent writes, this could create duplicates.

TaskForge uses MongoDB `bulkWrite` with `upsert: true`.

Relevant persistence logic:

```javascript
await ImportedRecord.bulkWrite(
    batch.map((record) => ({
        updateOne: {
            filter: {
                jobId: record.jobId,
                id: record.id
            },
            update: {
                $set: record
            },
            upsert: true
        }
    }))
);
```

### Why this works

The filter identifies a record using:

```javascript
{
    jobId: record.jobId,
    id: record.id
}
```

If the record exists, MongoDB updates it.

If the record does not exist, MongoDB inserts it.

Consequently, retrying the same batch does not create another copy of the same record, assuming the filter identifies the intended record uniquely.

**Important:** For production-grade enforcement, a unique compound MongoDB index on `{ jobId: 1, id: 1 }` should also be considered. Application-level upsert logic alone does not provide the same database-level uniqueness guarantee under every concurrent-write scenario.

---

# 6. Failure experiment 1 — Failure after checkpoint persistence

## Objective

Simulate a worker processing failure immediately after it saves checkpoint 2,500.

Verify that:
- The job fails.
- BullMQ retries it.
- The worker resumes from checkpoint 2,500.
- Previously persisted records are not duplicated.

## 6.1 Where the failure was injected

File:

`src/worker/csvImport.worker.js`

Inside the batch-processing loop, the worker already had this code:

```javascript
// Persist progress and checkpoint in MongoDB.
await dbJob.save();

console.log(
    `Inserted records: ${completedRecords}/${totalRecords}. ` +
    `Checkpoint: ${dbJob.checkpoint}. ` +
    `Progress: ${dbJob.progress}%`
);
```

Immediately after this code, we temporarily added the following failure injection:

```javascript
// TEMPORARY: Simulate one failure for a selected job.
if (
    dbJob._id.toString() === process.env.FAIL_JOB_ID &&
    dbJob.checkpoint >= 2500 &&
    dbJob.attempts === 1
) {
    throw new Error("Intentional concurrent failure test");
}
```

## 6.2 Understanding the failure condition

There are three conditions.

**Condition 1 — Select a particular job**

```javascript
dbJob._id.toString() === process.env.FAIL_JOB_ID
```

Only the job whose MongoDB ID matches the environment variable can fail.

This prevents unrelated jobs from triggering the test failure.

**Condition 2 — Wait until checkpoint 2,500**

```javascript
dbJob.checkpoint >= 2500
```

The failure is not triggered during the initial batches.

It occurs only after the checkpoint has been persisted.

**Condition 3 — Fail only on the first attempt**

```javascript
dbJob.attempts === 1
```

This ensures the failure is injected once.

When BullMQ retries the job, the worker increments the database job's attempt count. The condition is then false.

## 6.3 Starting the worker with the failure target

We first stopped the existing worker.

Then we submitted two jobs while the worker was stopped, so both remained queued.

Job A:

```text
6b2cbf7e7cb59eeaf73afd6b
```

Job B:

```text
6b2cbf9b7cb59eeaf73afd6c
```

We started the worker with Job A selected as the failure target:

```bash
FAIL_JOB_ID=6b2cbf7e7cb59eeaf73afd6b node src/worker.js
```

The API process remained running.

The worker started with:

```text
mongodb connected
taskforge worker has started
```

## 6.4 Observed failure

The logs showed:

```text
Inserted records: 2500/10000.
Checkpoint: 2500.
Progress: 25%

Job 21 failed: Intentional concurrent failure test
```

This confirmed that the failure occurred after the checkpoint had been saved.

## 6.5 Observed retry

BullMQ delivered the job again:

```text
Received job: 21

Job data: {
    jobId: '6b2cbf7e7cb59eeaf73afd6b'
}
```

The worker then logged:

```text
Saved checkpoint: 2500
Records remaining: 7500
Total batches: 15
```

This is the important result.

The worker did not start from zero. It resumed from the persisted checkpoint.

## 6.6 Final result

| Metric | Result |
|---|---:|
| Initial checkpoint | 2,500 |
| Records remaining | 7,500 |
| Final checkpoint | 10,000 |
| Final attempts | 2 |
| Final status | COMPLETED |
| Valid records | 10,000 |
| Invalid records | 0 |

---

# 7. Failure experiment 2 — Actual worker process crash

An application-level exception is not the same as an actual process crash.

To test process-crash recovery, we terminated the worker process using `kill -9`.

## 7.1 Temporary delay instrumentation

We temporarily added this instrumentation to slow down processing:

```javascript
const testDelayMs = Number(
    process.env.CSV_IMPORT_TEST_DELAY_MS || 0
);

if (testDelayMs > 0) {
    await new Promise((resolve) =>
        setTimeout(resolve, testDelayMs)
    );
}
```

This allowed us to observe the worker while it was processing.

The delay was temporary test instrumentation, not normal production logic.

## 7.2 Start the worker with a delay

```bash
CSV_IMPORT_TEST_DELAY_MS=1000 node src/worker.js
```

The delay gives us time to observe the job and terminate the process.

## 7.3 Find the worker process

We identified the worker process ID in the terminal/process list.

Then we terminated it:

```bash
kill -9 <WORKER_PID>
```

`kill -9` sends SIGKILL. The process cannot execute its normal shutdown or cleanup handlers.

## 7.4 Restart the worker

We started a new worker process:

```bash
node src/worker.js
```

BullMQ detected that the previous active job had become stalled and recovered it.

The logs showed a stalled-job recovery, including:

```text
stalledCounter: 1
attemptsMade: 1
```

The worker resumed the job and completed the import.

## 7.5 Final result

| Metric | Result |
|---|---:|
| Final status | COMPLETED |
| Database attempts | 2 |
| Checkpoint | 10,000 |
| Imported records | 10,000 |
| Duplicate records | 0 |

This experiment demonstrated recovery after an actual worker process termination.

**Important distinction:** This was BullMQ stalled-job recovery, not an ordinary exception thrown by the processor. The retry and stalled-job counters have different semantics.

---

# 8. Failure experiment 3 — Failure after persistence but before checkpoint

## Objective

Verify that records persisted after the most recent checkpoint are not duplicated when a retry starts from the older checkpoint.

Example:

```text
Checkpoint: 2500
```

The worker then persists another batch:

```text
Records persisted: 3000
Checkpoint: 2500
```

If the worker fails at this point, the next attempt resumes from 2,500.

Therefore, the records from 2,501 through 3,000 may be processed and written again.

This is precisely where idempotent upserts matter.

### Expected recovery behavior

```text
First attempt:
    Persist records 2501–3000
    Failure before checkpoint advances

Retry:
    Resume from checkpoint 2500
    Process records 2501–3000 again
    Upsert existing records
    Continue with remaining records
```

The expected outcome is still 10,000 unique records.

We tested this scenario, along with a partial batch persistence scenario in which the first 250 records of a 500-record batch had been persisted before failure.

Both tests completed successfully without duplicate records.

**Implementation note:** These experiments were controlled failure simulations. The exact injection code for these two earlier tests was not retained in the current project notes, so this section documents their tested behavior rather than claiming the illustrative sequence above was the exact code used.

---

# 9. Concurrent processing

After verifying recovery for a single job, we tested multiple jobs running through the same worker.

## 9.1 Default concurrency

Initially, the worker was configured without an explicit concurrency setting:

```javascript
const worker = new Worker(
    "csv-import-queue",
    async (queueJob) => {
        // Job processor
    },
    {
        connection
    }
);
```

BullMQ's default worker concurrency is 1.

Two queued jobs were processed sequentially.

```text
Job 15 starts
Job 15 completes
Job 16 starts
Job 16 completes
```

## 9.2 Increase concurrency to 2

We changed the Worker options:

```javascript
const worker = new Worker(
    "csv-import-queue",
    async (queueJob) => {
        // Job processor
    },
    {
        connection,
        concurrency: 2
    }
);
```

This permits up to two active job processors in the worker.

It does not create two Node.js processes or two CPU threads.

The asynchronous processors can overlap while performing I/O operations such as MongoDB reads and writes.

## 9.3 Concurrent execution test

We submitted two jobs.

The worker logs showed:

```text
Received job: 19
Received job: 20
```

Progress messages from both jobs were interleaved.

Both eventually completed successfully.

The aggregation result confirmed:

| Job | Count | Unique IDs |
|---|---:|---:|
| Job 19 | 10,000 | 10,000 |
| Job 20 | 10,000 | 10,000 |

## 9.4 Concurrent failure-isolation test

We then combined:
- `concurrency: 2`
- The temporary `FAIL_JOB_ID` failure injection
- Two independently queued jobs

The first job was configured to fail once after checkpoint 2,500.

The second job was not selected for failure.

The logs demonstrated:

```text
Received job: 21
Received job: 22
```

Job 21 failed:

```text
Job 21 failed: Intentional concurrent failure test
```

Job 21 was retried:

```text
Received job: 21
```

Meanwhile, Job 22 continued processing and completed:

```text
Job 22 completed. Valid: 10000, Invalid: 0
```

Job 21 subsequently completed:

```text
Job 21 completed. Valid: 10000, Invalid: 0
```

### Final job results

| Metric | Job 21 | Job 22 |
|---|---:|---:|
| Final status | COMPLETED | COMPLETED |
| Attempts | 2 | 1 |
| Checkpoint | 10,000 | 10,000 |
| Valid records | 10,000 | 10,000 |
| Invalid records | 0 | 0 |
| Progress | 100% | 100% |

This demonstrated that the failure and retry of one job did not prevent the other concurrent job from progressing.

---

# 10. Database integrity verification

We did not rely solely on worker logs.

We queried MongoDB to verify the persisted records.

The aggregation used was:

```javascript
db.importedrecords.aggregate([
    {
        $match: {
            jobId: {
                $in: [
                    ObjectId("6b2cbf7e7cb59eeaf73afd6b"),
                    ObjectId("6b2cbf9b7cb59eeaf73afd6c")
                ]
            }
        }
    },
    {
        $group: {
            _id: "$jobId",
            count: {
                $sum: 1
            },
            uniqueIds: {
                $addToSet: "$id"
            }
        }
    },
    {
        $project: {
            count: 1,
            uniqueRecordIds: {
                $size: "$uniqueIds"
            }
        }
    }
]);
```

### Actual result

```javascript
[
    {
        _id: "6b2cbf7e7cb59eeaf73afd6b",
        count: 10000,
        uniqueRecordIds: 10000
    },
    {
        _id: "6b2cbf9b7cb59eeaf73afd6c",
        count: 10000,
        uniqueRecordIds: 10000
    }
]
```

### What this verifies

- Each job persisted 10,000 records.
- Each job had 10,000 unique record IDs.
- No duplicate record IDs were present within either job.
- Records remained separated by their `jobId`.

This is stronger evidence than simply seeing `COMPLETED` in the job document.

---

# 11. Cleanup after testing

The temporary failure injection must not remain in the normal worker implementation.

We removed:

```javascript
// TEMPORARY: Simulate one failure for a selected job.
if (
    dbJob._id.toString() === process.env.FAIL_JOB_ID &&
    dbJob.checkpoint >= 2500 &&
    dbJob.attempts === 1
) {
    throw new Error("Intentional concurrent failure test");
}
```

We also removed the temporary delay instrumentation used for process-crash testing.

The permanent worker configuration remains:

```javascript
{
    connection,
    concurrency: 2
}
```

We then ran:

```bash
node --check src/worker/csvImport.worker.js
```

The command exited with code `0`.

Finally, we stopped the previous worker process and restarted the worker normally:

```bash
node src/worker.js
```

Observed startup:

```text
mongodb connected
taskforge worker has started
```

---

# 12. What we have established

| Capability | Experiment | Result |
|---|---|---|
| Normal processing | 10,000-record import | Passed |
| Checkpoint recovery | Failure after checkpoint 2,500 | Passed |
| Idempotent writes | Reprocessing previously persisted batches | Passed |
| Partial batch recovery | Failure after partial persistence | Passed |
| Process-crash recovery | Worker terminated with SIGKILL | Passed |
| Sequential execution | Default concurrency | Passed |
| Concurrent execution | Concurrency set to 2 | Passed |
| Independent retries | One concurrent job intentionally failed | Passed |
| Data isolation | Two jobs imported independently | Passed |
| Duplicate verification | MongoDB aggregation | Passed |

## 13. Important engineering limitations

These experiments are useful evidence, but they do not prove production readiness.

The following areas still need independent testing or implementation review:

1. **Database uniqueness:** Add a unique compound index on `{ jobId, id }` to enforce record identity at the database level.
2. **Concurrent duplicate delivery:** Test what happens if the same logical job is processed by multiple workers simultaneously.
3. **Worker scaling:** Test multiple worker processes and multiple machines, not just concurrency within one process.
4. **Resource limits:** Measure memory and CPU usage with larger CSV files.
5. **Queue and Redis recovery:** Test Redis restart and persistence behavior.
6. **Shutdown behavior:** Test graceful worker shutdown during an active import.
7. **Observability:** Add structured logs, metrics, and alerting for stalled and repeatedly failing jobs.
8. **Input limits:** Validate file size, record count, and CSV parsing limits.

A further consideration is that the current worker reads the CSV into arrays. This is reasonable for the tested 10,000-record workload, but larger files may require streaming and bounded-memory processing.

Also, checkpointing and upserts provide useful recovery behavior, but they do not make the entire workflow a single atomic transaction. The consistency guarantees must be considered across MongoDB writes, job state updates, and BullMQ delivery.
