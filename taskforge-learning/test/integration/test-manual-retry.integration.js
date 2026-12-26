const fs = require("fs");
const path = require("path");
const assert = require("assert");

const TEST_MONGO_URI =
    process.env.TEST_MONGO_URI ||
    "mongodb://127.0.0.1:27099/taskforge_manual_retry_test";
const TEST_REDIS_HOST = process.env.TEST_REDIS_HOST || "127.0.0.1";
const TEST_REDIS_PORT = process.env.TEST_REDIS_PORT || "6399";

process.env.MONGO_URI = TEST_MONGO_URI;
process.env.REDIS_HOST = TEST_REDIS_HOST;
process.env.REDIS_PORT = TEST_REDIS_PORT;

const mongoose = require("mongoose");
const { QueueEvents } = require("bullmq");

const Job = require("../../src/models/Job");
const ImportedRecord = require("../../src/models/ImportedRecord");
const csvImportQueue = require("../../src/queues/csvImport.queue");
const connection = require("../../src/config/redis");
const jobService = require("../../src/services/jobService");
const { createCsvImportWorker } = require("../../src/workers/csvImport.worker");

const PROJECT_ROOT = path.resolve(__dirname, "../..");
const TMP_CSV_ABS = path.join(__dirname, "tmp-manual-retry-test.csv");
const TMP_CSV_REL = path.relative(PROJECT_ROOT, TMP_CSV_ABS);

function generateCsv(filePath, count) {
    const lines = ["id,name,email,age"];
    for (let i = 1; i <= count; i++) {
        lines.push(`${i},User ${i},user${i}@example.com,${20 + (i % 40)}`);
    }
    fs.writeFileSync(filePath, lines.join("\n"), "utf8");
}

function waitForEvent(queueEvents, eventName, targetJobId, timeoutMs = 30000) {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
            cleanup();
            reject(new Error(`Timed out waiting for ${eventName} on ${targetJobId}`));
        }, timeoutMs);

        function onEvent(args) {
            if (args.jobId === targetJobId) {
                cleanup();
                resolve(args);
            }
        }

        function cleanup() {
            clearTimeout(timer);
            queueEvents.off(eventName, onEvent);
        }

        queueEvents.on(eventName, onEvent);
    });
}

async function waitForFinalFailedState(jobId, timeoutMs = 30000) {
    const deadline = Date.now() + timeoutMs;

    while (Date.now() < deadline) {
        const bullJob = await csvImportQueue.getJob(jobId);
        const bullState = bullJob ? await bullJob.getState() : null;
        const dbJob = await Job.findById(jobId);

        if (
            bullState === "failed" &&
            dbJob &&
            dbJob.status === "FAILED" &&
            dbJob.attempts === 3
        ) {
            return dbJob;
        }

        await new Promise((resolve) => setTimeout(resolve, 100));
    }

    throw new Error(`Timed out waiting for final FAILED state on job ${jobId}`);
}

async function run() {
    generateCsv(TMP_CSV_ABS, 1002);

    const queueEvents = new QueueEvents("csv-import-queue", {
        connection: {
            host: TEST_REDIS_HOST,
            port: Number(TEST_REDIS_PORT),
            maxRetriesPerRequest: null
        }
    });

    let worker = null;

    try {
        await mongoose.connect(TEST_MONGO_URI);
        await Job.init();
        await ImportedRecord.init();
        await csvImportQueue.obliterate({ force: true });
        await Job.deleteMany({});
        await ImportedRecord.deleteMany({});

        worker = createCsvImportWorker();
        await worker.waitUntilReady();
        await queueEvents.waitUntilReady();

        const originalBulkWrite = ImportedRecord.bulkWrite.bind(ImportedRecord);
        let bulkWriteCalls = 0;

        // Fail attempts 1-3 after persisting batch 1 on attempt 1; fail attempt 1 of manual retry;
        // succeed on attempt 2 of manual retry (proving fresh 3-attempt allowance + idempotent upsert).
        ImportedRecord.bulkWrite = async function (ops, ...rest) {
            bulkWriteCalls++;
            if (bulkWriteCalls === 1) {
                // Persist batch 1 (500 records), then fail before checkpoint advances.
                await originalBulkWrite(ops, ...rest);
                throw new Error("Simulated failure after batch 1");
            }
            if (bulkWriteCalls === 2 || bulkWriteCalls === 3) {
                throw new Error(`Simulated failure #${bulkWriteCalls}`);
            }
            if (bulkWriteCalls === 4) {
                // First attempt of the manual retry cycle fails; BullMQ must still have 2 retries left.
                throw new Error("Simulated failure on manual retry attempt 1");
            }
            return originalBulkWrite(ops, ...rest);
        };

        const createdJob = await jobService.createJob({
            type: "CSV_IMPORT",
            payload: { filePath: TMP_CSV_REL }
        });
        const jobId = createdJob._id.toString();

        // Wait until both BullMQ (state='failed') and MongoDB (status='FAILED', attempts=3) confirm exhaustion.
        const failedDbJob = await waitForFinalFailedState(jobId, 30000);
        assert.strictEqual(failedDbJob.manualRetryCount, 0);

        const completionPromise = waitForEvent(queueEvents, "completed", jobId, 30000);

        // Fire two concurrent manual retry requests against real MongoDB and Redis.
        const [retryResult1, retryResult2] = await Promise.allSettled([
            jobService.retryJob(jobId),
            jobService.retryJob(jobId)
        ]);

        const fulfilled = [retryResult1, retryResult2].filter((r) => r.status === "fulfilled");
        const rejected = [retryResult1, retryResult2].filter((r) => r.status === "rejected");

        assert.strictEqual(fulfilled.length, 1, "Expected exactly one concurrent retry to succeed");
        assert.strictEqual(rejected.length, 1, "Expected exactly one concurrent retry to be rejected");
        assert.strictEqual(rejected[0].reason.status, 409);
        assert.strictEqual(fulfilled[0].value.manualRetryCount, 1);

        await completionPromise;

        const finalDbJob = await Job.findById(jobId);
        assert.strictEqual(finalDbJob.status, "COMPLETED");
        assert.strictEqual(finalDbJob.attempts, 2); // Failed once, succeeded on 2nd attempt of cycle 2
        assert.strictEqual(finalDbJob.manualRetryCount, 1);
        assert.strictEqual(finalDbJob.retryInProgress, false);
        assert.strictEqual(finalDbJob.pendingRetryToken, null);
        assert.strictEqual(finalDbJob.checkpoint, 1002);

        const recordCount = await ImportedRecord.countDocuments({ jobId: finalDbJob._id });
        const distinctIds = await ImportedRecord.distinct("id", { jobId: finalDbJob._id });
        assert.strictEqual(recordCount, 1002);
        assert.strictEqual(distinctIds.length, 1002);

        console.log(
            `[PASS] Manual Retry Integration (Concurrent): status=${finalDbJob.status}, manualRetryCount=${finalDbJob.manualRetryCount}, attempts=${finalDbJob.attempts}, records=${recordCount}, distinctIds=${distinctIds.length}`
        );

        // Scenario 2: Ambiguous Redis ack failure against real MongoDB and Redis.
        // Fail all 3 attempts of a second job, then simulate bullJob.retry() succeeding in Redis
        // while throwing a lost-ack error back to retryJob().
        let job2Calls = 0;
        ImportedRecord.bulkWrite = async function (ops, ...rest) {
            job2Calls++;
            if (job2Calls <= 3) {
                throw new Error(`Job2 simulated failure #${job2Calls}`);
            }
            return originalBulkWrite(ops, ...rest);
        };

        const job2 = await jobService.createJob({
            type: "CSV_IMPORT",
            payload: { filePath: TMP_CSV_REL }
        });
        const job2Id = job2._id.toString();

        await waitForFinalFailedState(job2Id, 30000);

        const originalGetJob = csvImportQueue.getJob.bind(csvImportQueue);
        csvImportQueue.getJob = async (id) => {
            const realBullJob = await originalGetJob(id);
            if (!realBullJob || id !== job2Id) {
                return realBullJob;
            }
            const realRetry = realBullJob.retry.bind(realBullJob);
            realBullJob.retry = async (...args) => {
                await realRetry(...args);
                throw new Error("Simulated lost Redis acknowledgement");
            };
            return realBullJob;
        };

        const job2CompletionPromise = waitForEvent(queueEvents, "completed", job2Id, 30000);
        try {
            const reconciledJob2 = await jobService.retryJob(job2Id);
            assert.strictEqual(reconciledJob2.manualRetryCount, 1);
            assert.strictEqual(reconciledJob2.pendingRetryToken, null);
        } finally {
            csvImportQueue.getJob = originalGetJob;
        }

        await job2CompletionPromise;

        const finalJob2 = await Job.findById(job2Id);
        assert.strictEqual(finalJob2.status, "COMPLETED");
        assert.strictEqual(finalJob2.manualRetryCount, 1);
        assert.strictEqual(finalJob2.attempts, 1);
        assert.strictEqual(finalJob2.retryInProgress, false);
        assert.strictEqual(finalJob2.pendingRetryToken, null);

        const job2Records = await ImportedRecord.countDocuments({ jobId: finalJob2._id });
        assert.strictEqual(job2Records, 1002);

        console.log(
            `[PASS] Manual Retry Integration (Ambiguous Ack): status=${finalJob2.status}, manualRetryCount=${finalJob2.manualRetryCount}, attempts=${finalJob2.attempts}, records=${job2Records}`
        );

        // Scenario 3: Fast-worker integration test against real MongoDB and Redis.
        // Barrier ensures worker consumes pendingRetryToken and increments manualRetryCount BEFORE API Phase 3 runs.
        let job3Calls = 0;
        let resolveWorkerConsumed = null;
        const workerConsumedPromise = new Promise((resolve) => {
            resolveWorkerConsumed = resolve;
        });

        let job3Id = null;

        ImportedRecord.bulkWrite = async function (ops, ...rest) {
            job3Calls++;
            if (job3Calls <= 3) {
                throw new Error(`Job3 simulated failure #${job3Calls}`);
            }
            const firstOpJobId = String(ops[0]?.updateOne?.filter?.jobId);
            if (firstOpJobId === job3Id && resolveWorkerConsumed) {
                resolveWorkerConsumed();
                resolveWorkerConsumed = null;
            }
            return originalBulkWrite(ops, ...rest);
        };

        const job3 = await jobService.createJob({
            type: "CSV_IMPORT",
            payload: { filePath: TMP_CSV_REL }
        });
        job3Id = job3._id.toString();

        await waitForFinalFailedState(job3Id, 30000);

        csvImportQueue.getJob = async (id) => {
            const realBullJob = await originalGetJob(id);
            if (!realBullJob || id !== job3Id) {
                return realBullJob;
            }
            const realRetry = realBullJob.retry.bind(realBullJob);
            realBullJob.retry = async (...args) => {
                await realRetry(...args);
                // Hold API finalization until the real worker has consumed pendingRetryToken.
                await workerConsumedPromise;
            };
            return realBullJob;
        };

        const job3CompletionPromise = waitForEvent(queueEvents, "completed", job3Id, 30000);
        try {
            const apiJob3 = await jobService.retryJob(job3Id);
            assert.strictEqual(apiJob3.manualRetryCount, 1);
            assert.strictEqual(apiJob3.pendingRetryToken, null);
            assert.strictEqual(apiJob3.retryInProgress, false);
        } finally {
            csvImportQueue.getJob = originalGetJob;
        }

        await job3CompletionPromise;

        const finalJob3 = await Job.findById(job3Id);
        assert.strictEqual(finalJob3.status, "COMPLETED");
        assert.strictEqual(finalJob3.manualRetryCount, 1);
        assert.strictEqual(finalJob3.attempts, 1);
        assert.strictEqual(finalJob3.retryInProgress, false);
        assert.strictEqual(finalJob3.pendingRetryToken, null);

        const job3Records = await ImportedRecord.countDocuments({ jobId: finalJob3._id });
        const job3DistinctIds = await ImportedRecord.distinct("id", { jobId: finalJob3._id });
        assert.strictEqual(job3Records, 1002);
        assert.strictEqual(job3DistinctIds.length, 1002);

        console.log(
            `[PASS] Manual Retry Integration (Fast Worker): status=${finalJob3.status}, manualRetryCount=${finalJob3.manualRetryCount}, attempts=${finalJob3.attempts}, records=${job3Records}, distinctIds=${job3DistinctIds.length}`
        );
    } finally {
        if (fs.existsSync(TMP_CSV_ABS)) {
            fs.unlinkSync(TMP_CSV_ABS);
        }
        await queueEvents.close().catch(() => {});
        if (worker) {
            await worker.close(true).catch(() => {});
        }
        await csvImportQueue.close().catch(() => {});
        await connection.quit().catch(() => {});
        await mongoose.disconnect().catch(() => {});
    }
}

run().catch((err) => {
    console.error("Manual retry integration test failed:", err);
    process.exit(1);
});
