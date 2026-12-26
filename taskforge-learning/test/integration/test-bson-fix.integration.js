const fs = require("fs");
const path = require("path");
const assert = require("assert");
const { fork } = require("child_process");
const { BSON } = require("bson");

// Configure isolated test MongoDB and Redis BEFORE requiring any src/ modules
const TEST_MONGO_URI =
    process.env.TEST_MONGO_URI || "mongodb://127.0.0.1:27099/taskforge_bson_fix_test";
const TEST_REDIS_HOST = process.env.TEST_REDIS_HOST || "127.0.0.1";
const TEST_REDIS_PORT = process.env.TEST_REDIS_PORT || "6399";

process.env.NODE_ENV = "test";
process.env.MONGO_URI = TEST_MONGO_URI;
process.env.TEST_MONGO_URI = TEST_MONGO_URI;
process.env.REDIS_HOST = TEST_REDIS_HOST;
process.env.REDIS_PORT = TEST_REDIS_PORT;

const mongoose = require("mongoose");
const { QueueEvents } = require("bullmq");

const Job = require("../../src/models/Job");
const ImportedRecord = require("../../src/models/ImportedRecord");
const ImportError = require("../../src/models/ImportError");
const csvImportQueue = require("../../src/queues/csvImport.queue");
const connection = require("../../src/config/redis");
const { createCsvImportWorker } = require("../../src/workers/csvImport.worker");

const PROJECT_ROOT = path.resolve(__dirname, "../..");
const LARGE_CSV_ABS_PATH = path.join(__dirname, "tmp-250k-bson-test.csv");
const LARGE_CSV_REL_PATH = path.relative(PROJECT_ROOT, LARGE_CSV_ABS_PATH);
const RETRY_CSV_ABS_PATH = path.join(__dirname, "tmp-retry-test.csv");
const RETRY_CSV_REL_PATH = path.relative(PROJECT_ROOT, RETRY_CSV_ABS_PATH);

const GLOBAL_TIMEOUT_MS = 180000;
const MONGO_MAX_BSON_BYTES = 16 * 1024 * 1024;
const SUMMARY_MAX_EXPECTED_BYTES = 1024;

function waitForJobCompletion(
    queueEvents,
    targetJobId,
    timeoutMs = 60000,
    signal = null,
    queue = null
) {
    return new Promise((resolve, reject) => {
        if (signal && signal.aborted) {
            return reject(signal.reason || new Error("Aborted"));
        }

        const timer = setTimeout(() => {
            cleanup();
            reject(new Error(`Timed out waiting for BullMQ job ${targetJobId} after ${timeoutMs}ms`));
        }, timeoutMs);

        function onAbort() {
            cleanup();
            reject(signal.reason || new Error(`Aborted waiting for BullMQ job ${targetJobId}`));
        }

        function onCompleted({ jobId, returnvalue }) {
            if (String(jobId) === String(targetJobId)) {
                cleanup();
                resolve({ status: "completed", returnvalue });
            }
        }

        async function onFailed({ jobId, failedReason }) {
            if (String(jobId) === String(targetJobId)) {
                if (queue) {
                    const job = await queue.getJob(targetJobId);
                    const maxAttempts = (job && job.opts && job.opts.attempts) || 1;
                    if (job && job.attemptsMade < maxAttempts) {
                        return;
                    }
                }
                cleanup();
                reject(new Error(`BullMQ job ${targetJobId} failed: ${failedReason}`));
            }
        }

        function cleanup() {
            clearTimeout(timer);
            if (signal) {
                signal.removeEventListener("abort", onAbort);
            }
            queueEvents.off("completed", onCompleted);
            queueEvents.off("failed", onFailed);
        }

        if (signal) {
            signal.addEventListener("abort", onAbort, { once: true });
        }
        queueEvents.on("completed", onCompleted);
        queueEvents.on("failed", onFailed);
    });
}

const STALLED_WORKER_PATH = path.resolve(
    __dirname,
    "..",
    "helpers",
    "stalled-worker.js"
);
const WORKER_RUNNER_PATH = path.resolve(
    PROJECT_ROOT,
    "src",
    "workers",
    "workerRunner.js"
);
const GRACEFUL_PRELOAD_PATH = path.resolve(
    __dirname,
    "..",
    "helpers",
    "graceful-shutdown-preload.js"
);

function waitForChildMessage(child, expectedType, timeoutMs = 30000) {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
            cleanup();
            reject(
                new Error(`Timed out waiting for child message: ${expectedType}`)
            );
        }, timeoutMs);

        function onMessage(message) {
            if (message?.type === expectedType) {
                cleanup();
                resolve(message);
            }
        }

        function onError(error) {
            cleanup();
            reject(error);
        }

        function onExit(code, signal) {
            cleanup();
            reject(
                new Error(
                    `Child exited before ${expectedType}. code=${code}, signal=${signal}`
                )
            );
        }

        function cleanup() {
            clearTimeout(timer);
            child.off("message", onMessage);
            child.off("error", onError);
            child.off("exit", onExit);
        }

        child.on("message", onMessage);
        child.on("error", onError);
        child.on("exit", onExit);
    });
}

function startChildWorker(mode, targetJobId) {
    const child = fork(STALLED_WORKER_PATH, [], {
        env: {
            ...process.env,
            WORKER_MODE: mode,
            TARGET_MONGO_JOB_ID: String(targetJobId)
        },
        stdio: ["inherit", "inherit", "inherit", "ipc"]
    });

    const exitPromise = new Promise((resolve) => {
        child.once("exit", (code, signal) => {
            resolve({ code, signal });
        });
    });

    return {
        child,
        exitPromise
    };
}

async function stopChildWorker(child, exitPromise) {
    if (child.exitCode !== null || child.signalCode !== null) {
        return exitPromise;
    }

    child.send({ type: "shutdown" });

    let timer;

    const gracefulExit = await Promise.race([
        exitPromise,
        new Promise((resolve) => {
            timer = setTimeout(() => resolve(null), 5000);
        })
    ]);

    clearTimeout(timer);

    if (gracefulExit) {
        return gracefulExit;
    }

    child.kill("SIGKILL");
    return exitPromise;
}

function generateLargeCsvFile(filePath, count) {
    const stream = fs.createWriteStream(filePath, { encoding: "utf8" });
    return new Promise((resolve, reject) => {
        stream.on("error", reject);
        stream.on("finish", resolve);

        stream.write("id,name,email,age\n");
        let i = 1;
        function writeChunk() {
            let ok = true;
            while (i <= count && ok) {
                const line = `${i},User ${i},user${i}@example.com,${20 + (i % 50)}\n`;
                ok = stream.write(line);
                i++;
            }
            if (i <= count) {
                stream.once("drain", writeChunk);
            } else {
                stream.end();
            }
        }
        writeChunk();
    });
}

async function cleanTestState() {
    let parsedMongo;
    try {
        parsedMongo = new URL(TEST_MONGO_URI);
    } catch {
        throw new Error(`Invalid TEST_MONGO_URI: ${TEST_MONGO_URI}`);
    }

    if (
        parsedMongo.hostname !== "127.0.0.1" ||
        parsedMongo.port !== "27099" ||
        parsedMongo.pathname !== "/taskforge_bson_fix_test" ||
        TEST_REDIS_HOST !== "127.0.0.1" ||
        TEST_REDIS_PORT !== "6399"
    ) {
        throw new Error(
            `Refusing to clean non-isolated endpoints: MONGO=${TEST_MONGO_URI}, REDIS=${TEST_REDIS_HOST}:${TEST_REDIS_PORT}`
        );
    }
    await Job.deleteMany({});
    await ImportedRecord.deleteMany({});
    await ImportError.deleteMany({});
    await csvImportQueue.obliterate({ force: true });
}

async function run() {
    const queueEvents = new QueueEvents("csv-import-queue", {
        connection: {
            host: TEST_REDIS_HOST,
            port: Number(TEST_REDIS_PORT),
            maxRetriesPerRequest: null
        }
    });

    const controller = new AbortController();
    const { signal } = controller;

    let workerAProcess = null;
    let workerBProcess = null;
    let gracefulWorkerProcess = null;
    let mainWorkerClosed = false;
    let worker = null;

    const globalTimer = setTimeout(() => {
        controller.abort(new Error(`Global integration test timeout (${GLOBAL_TIMEOUT_MS}ms) exceeded.`));
    }, GLOBAL_TIMEOUT_MS);
    globalTimer.unref();

    async function executeTests() {
        await mongoose.connect(TEST_MONGO_URI);
        await ImportedRecord.init();
        await ImportError.init();
        await Job.init();
        worker = createCsvImportWorker();
        await worker.waitUntilReady();
        await queueEvents.waitUntilReady();
        signal.throwIfAborted();

        // -----------------------------------------------------------------
        // Test A + Test C: Small CSV (sample.csv) & MongoDB persistence check
        // -----------------------------------------------------------------
        await cleanTestState();
        signal.throwIfAborted();
        console.log("\n[Test A] Running small CSV import (sample.csv)...");

        const smallDbJob = await Job.create({
            type: "CSV_IMPORT",
            payload: { filePath: "test/fixtures/sample.csv" }
        });

        const smallBullJobId = `bson-test-small-${Date.now()}-${smallDbJob._id}`;
        const smallCompletionPromise = waitForJobCompletion(
            queueEvents,
            smallBullJobId,
            30000,
            signal
        );

        await csvImportQueue.add(
            "csv-import",
            { jobId: smallDbJob._id.toString() },
            { jobId: smallBullJobId, attempts: 1 }
        );

        await smallCompletionPromise;
        signal.throwIfAborted();

        // Test C: Re-fetch persisted Job document from MongoDB
        const persistedSmallJob = await Job.findById(smallDbJob._id);
        assert.ok(persistedSmallJob, "Persisted small Job document must exist in MongoDB");
        assert.strictEqual(persistedSmallJob.status, "COMPLETED");
        assert.strictEqual(persistedSmallJob.progress, 100);
        assert.strictEqual(persistedSmallJob.checkpoint, 2);
        assert.strictEqual(persistedSmallJob.error, null);
        assert.deepStrictEqual(persistedSmallJob.result, {
            totalRecords: 4,
            validRecords: 2,
            invalidRecords: 2
        });
        assert.strictEqual(persistedSmallJob.result.records, undefined);
        assert.strictEqual(persistedSmallJob.result.errors, undefined);

        const smallPersistedCount = await ImportedRecord.countDocuments({
            jobId: smallDbJob._id
        });
        assert.strictEqual(smallPersistedCount, 2);
        console.log("[PASS] Test A + Test C (Small CSV):", persistedSmallJob.result);

        // -----------------------------------------------------------------
        // Test B + Test C: Large CSV (250,000 records) BSON regression
        // -----------------------------------------------------------------
        await cleanTestState();
        signal.throwIfAborted();
        console.log("\n[Test B] Generating 250,000-record CSV...");
        await generateLargeCsvFile(LARGE_CSV_ABS_PATH, 250000);
        signal.throwIfAborted();

        const largeDbJob = await Job.create({
            type: "CSV_IMPORT",
            payload: { filePath: LARGE_CSV_REL_PATH }
        });

        const largeBullJobId = `bson-test-large-${Date.now()}-${largeDbJob._id}`;
        const largeCompletionPromise = waitForJobCompletion(
            queueEvents,
            largeBullJobId,
            90000,
            signal
        );

        const startMs = Date.now();
        await csvImportQueue.add(
            "csv-import",
            { jobId: largeDbJob._id.toString() },
            { jobId: largeBullJobId, attempts: 1 }
        );

        await largeCompletionPromise;
        signal.throwIfAborted();
        const durationMs = Date.now() - startMs;

        // Test C: Re-fetch persisted Job document from MongoDB
        const persistedLargeJob = await Job.findById(largeDbJob._id);
        assert.ok(persistedLargeJob, "Persisted large Job document must exist in MongoDB");
        assert.strictEqual(persistedLargeJob.status, "COMPLETED");
        assert.strictEqual(persistedLargeJob.progress, 100);
        assert.strictEqual(persistedLargeJob.checkpoint, 250000);
        assert.strictEqual(persistedLargeJob.error, null);
        assert.deepStrictEqual(persistedLargeJob.result, {
            totalRecords: 250000,
            validRecords: 250000,
            invalidRecords: 0
        });
        assert.strictEqual(persistedLargeJob.result.records, undefined);
        assert.strictEqual(persistedLargeJob.result.errors, undefined);

        const bsonSizeBytes = BSON.calculateObjectSize(persistedLargeJob.toObject());
        assert.ok(
            bsonSizeBytes < MONGO_MAX_BSON_BYTES,
            `BSON size ${bsonSizeBytes} must be below 16 MiB (${MONGO_MAX_BSON_BYTES})`
        );
        assert.ok(
            bsonSizeBytes < SUMMARY_MAX_EXPECTED_BYTES,
            `Summary-only Job BSON size ${bsonSizeBytes} expected < ${SUMMARY_MAX_EXPECTED_BYTES} bytes`
        );

        const largePersistedCount = await ImportedRecord.countDocuments({
            jobId: largeDbJob._id
        });
        assert.strictEqual(largePersistedCount, 250000);

        console.log(
            `[PASS] Test B + Test C (250,000 CSV): duration=${durationMs}ms, bsonSize=${bsonSizeBytes} bytes, persistedRecords=${largePersistedCount}`
        );

        // -----------------------------------------------------------------
        // Test D: Retry after batch-1 persistence failure (1,002 records)
        // -----------------------------------------------------------------
        await cleanTestState();
        signal.throwIfAborted();
        console.log("\n[Test D] Generating 1,002-record CSV for retry test...");
        await generateLargeCsvFile(RETRY_CSV_ABS_PATH, 1002);
        signal.throwIfAborted();

        const retryDbJob = await Job.create({
            type: "CSV_IMPORT",
            payload: { filePath: RETRY_CSV_REL_PATH }
        });

        const retryBullJobId = `bson-test-retry-${Date.now()}-${retryDbJob._id}`;
        const retryCompletionPromise = waitForJobCompletion(
            queueEvents,
            retryBullJobId,
            30000,
            signal,
            csvImportQueue
        );

        // Test-only fault injection via wrapper (no production worker hooks)
        const origBulkWrite = ImportedRecord.bulkWrite.bind(ImportedRecord);
        let injectedFailureDone = false;
        ImportedRecord.bulkWrite = async function (ops, ...rest) {
            const res = await origBulkWrite(ops, ...rest);
            const firstOpJobId = ops[0] && ops[0].updateOne && ops[0].updateOne.filter && ops[0].updateOne.filter.jobId;
            if (!injectedFailureDone && String(firstOpJobId) === String(retryDbJob._id)) {
                injectedFailureDone = true;
                ImportedRecord.bulkWrite = origBulkWrite;
                throw new Error("Intentional test failure after batch 1");
            }
            return res;
        };

        try {
            await csvImportQueue.add(
                "csv-import",
                {
                    jobId: retryDbJob._id.toString()
                },
                {
                    jobId: retryBullJobId,
                    attempts: 2,
                    backoff: {
                        type: "fixed",
                        delay: 500
                    }
                }
            );

            await retryCompletionPromise;
        } finally {
            ImportedRecord.bulkWrite = origBulkWrite;
        }
        signal.throwIfAborted();

        const persistedRetryJob = await Job.findById(retryDbJob._id);
        assert.ok(persistedRetryJob, "Persisted retry Job document must exist in MongoDB");
        assert.strictEqual(persistedRetryJob.status, "COMPLETED");
        assert.strictEqual(persistedRetryJob.progress, 100);
        assert.strictEqual(persistedRetryJob.checkpoint, 1002);
        assert.strictEqual(persistedRetryJob.attempts, 2);
        assert.strictEqual(persistedRetryJob.error, null);
        assert.deepStrictEqual(persistedRetryJob.result, {
            totalRecords: 1002,
            validRecords: 1002,
            invalidRecords: 0
        });

        const importedRecordCount = await ImportedRecord.countDocuments({
            jobId: retryDbJob._id
        });
        assert.equal(importedRecordCount, 1002);

        const importErrorCount = await ImportError.countDocuments({
            jobId: retryDbJob._id
        });
        assert.strictEqual(importErrorCount, 0);

        console.log(
            `[PASS] Test D (Retry 1,002 CSV): attempts=${persistedRetryJob.attempts}, checkpoint=${persistedRetryJob.checkpoint}, importedRecords=${importedRecordCount}, importErrors=${importErrorCount}`
        );

        // -----------------------------------------------------------------
        // Test E: Worker crash and stalled-job recovery (1,002 records)
        // -----------------------------------------------------------------
        await cleanTestState();
        signal.throwIfAborted();

        console.log("\n[Test E] Starting worker crash and stalled recovery test...");

        await generateLargeCsvFile(RETRY_CSV_ABS_PATH, 1002);

        const stalledDbJob = await Job.create({
            type: "CSV_IMPORT",
            payload: {
                filePath: RETRY_CSV_REL_PATH
            }
        });

        const stalledBullJobId =
            `bson-test-stalled-${Date.now()}-${stalledDbJob._id}`;

        // Close the original worker before starting the isolated child workers.
        await worker.close();
        mainWorkerClosed = true;

        console.log("[Test E] Starting Worker A...");

        const workerA = startChildWorker(
            "crash-after-first-batch",
            stalledDbJob._id
        );

        workerAProcess = workerA;

        await waitForChildMessage(workerA.child, "ready");

        signal.throwIfAborted();

        let stalledEventObserved = false;

        const onStalled = (event) => {
            if (event.jobId === stalledBullJobId) {
                stalledEventObserved = true;
                console.log("[Test E] BullMQ emitted stalled event.");
            }
        };

        queueEvents.on("stalled", onStalled);

        // Register completion listener before adding the job.
        const stalledCompletionPromise = waitForJobCompletion(
            queueEvents,
            stalledBullJobId,
            120000,
            signal,
            csvImportQueue
        );

        await csvImportQueue.add(
            "csv-import",
            {
                jobId: stalledDbJob._id.toString()
            },
            {
                jobId: stalledBullJobId,
                attempts: 1
            }
        );

        // Wait until Worker A has persisted its first batch.
        const batchMessage = await waitForChildMessage(
            workerA.child,
            "batch-persisted",
            60000
        );

        assert.strictEqual(batchMessage.count, 500);

        console.log("[Test E] Worker A persisted batch 1.");

        // Verify the failure window before killing Worker A.
        const stateBeforeCrash = await Job.findById(stalledDbJob._id);

        assert.strictEqual(stateBeforeCrash.status, "PROCESSING");
        assert.strictEqual(stateBeforeCrash.progress, 0);
        assert.strictEqual(stateBeforeCrash.checkpoint, 0);

        const recordsBeforeCrash = await ImportedRecord.countDocuments({
            jobId: stalledDbJob._id
        });

        assert.strictEqual(recordsBeforeCrash, 500);

        console.log(
            "[Test E] Verified 500 persisted records and checkpoint 0."
        );

        // Kill Worker A without allowing graceful shutdown.
        console.log("[Test E] Killing Worker A with SIGKILL...");

        workerA.child.kill("SIGKILL");

        const workerAExit = await workerA.exitPromise;

        assert.strictEqual(workerAExit.signal, "SIGKILL");

        workerAProcess = null;

        console.log("[Test E] Worker A terminated.");

        // Start Worker B. It should detect and recover the stalled job.
        console.log("[Test E] Starting Worker B...");

        const workerB = startChildWorker(
            "recovery",
            stalledDbJob._id
        );

        workerBProcess = workerB;

        await waitForChildMessage(workerB.child, "ready");

        signal.throwIfAborted();

        // Wait for BullMQ to recover and complete the job.
        try {
            await stalledCompletionPromise;
        } finally {
            queueEvents.off("stalled", onStalled);
        }

        assert.strictEqual(
            stalledEventObserved,
            true,
            "Expected BullMQ to emit a stalled event for the crashed job"
        );

        signal.throwIfAborted();

        console.log("[Test E] BullMQ recovered and completed the job.");

        // Verify final MongoDB state.
        const recoveredJob = await Job.findById(stalledDbJob._id);

        assert.ok(recoveredJob);

        assert.strictEqual(recoveredJob.status, "COMPLETED");
        assert.strictEqual(recoveredJob.progress, 100);
        assert.strictEqual(recoveredJob.checkpoint, 1002);
        assert.strictEqual(recoveredJob.attempts, 2);
        assert.strictEqual(recoveredJob.error, null);

        assert.deepStrictEqual(recoveredJob.result, {
            totalRecords: 1002,
            validRecords: 1002,
            invalidRecords: 0
        });

        const recoveredRecordCount = await ImportedRecord.countDocuments({
            jobId: stalledDbJob._id
        });

        assert.strictEqual(recoveredRecordCount, 1002);

        const distinctIds = await ImportedRecord.distinct("id", {
            jobId: stalledDbJob._id
        });

        assert.strictEqual(distinctIds.length, 1002);

        const recoveredErrorCount = await ImportError.countDocuments({
            jobId: stalledDbJob._id
        });

        assert.strictEqual(recoveredErrorCount, 0);

        console.log(
            `[PASS] Test E: status=${recoveredJob.status}, ` +
            `attempts=${recoveredJob.attempts}, ` +
            `checkpoint=${recoveredJob.checkpoint}, ` +
            `records=${recoveredRecordCount}, ` +
            `distinctIds=${distinctIds.length}`
        );

        // Gracefully stop Worker B.
        await stopChildWorker(workerB.child, workerB.exitPromise);

        workerBProcess = null;

        // -----------------------------------------------------------------
        // Test F: Graceful worker shutdown on SIGTERM (workerRunner.js)
        // -----------------------------------------------------------------
        await cleanTestState();
        signal.throwIfAborted();

        console.log("\n[Test F] Starting graceful worker shutdown test...");

        await generateLargeCsvFile(RETRY_CSV_ABS_PATH, 1002);

        const gracefulDbJob = await Job.create({
            type: "CSV_IMPORT",
            payload: {
                filePath: RETRY_CSV_REL_PATH
            }
        });

        const gracefulBullJobId =
            `bson-test-graceful-${Date.now()}-${gracefulDbJob._id}`;

        const gracefulChild = fork(WORKER_RUNNER_PATH, [], {
            execArgv: ["-r", GRACEFUL_PRELOAD_PATH],
            env: {
                ...process.env,
                TARGET_MONGO_JOB_ID: String(gracefulDbJob._id)
            },
            stdio: ["ignore", "pipe", "pipe", "ipc"]
        });

        const gracefulExitPromise = new Promise((resolve) => {
            gracefulChild.once("exit", (code, sig) => {
                resolve({ code, signal: sig });
            });
        });

        gracefulWorkerProcess = {
            child: gracefulChild,
            exitPromise: gracefulExitPromise
        };

        await new Promise((resolve, reject) => {
            const timer = setTimeout(() => {
                cleanup();
                reject(new Error("Timed out waiting for workerRunner.js ready output"));
            }, 30000);

            let stdoutBuf = "";
            let stderrBuf = "";

            function onStdout(chunk) {
                const text = chunk.toString();
                process.stdout.write(text);
                stdoutBuf += text;
                if (stdoutBuf.includes("TaskForge worker is ready")) {
                    cleanup();
                    resolve();
                }
            }

            function onStderr(chunk) {
                const text = chunk.toString();
                process.stderr.write(text);
                stderrBuf += text;
            }

            function onExit(code, sig) {
                cleanup();
                reject(
                    new Error(
                        `workerRunner.js exited before ready: code=${code}, signal=${sig}, stderr=${stderrBuf}`
                    )
                );
            }

            function cleanup() {
                clearTimeout(timer);
                gracefulChild.stdout.off("data", onStdout);
                gracefulChild.stderr.off("data", onStderr);
                gracefulChild.off("exit", onExit);
            }

            gracefulChild.stdout.on("data", onStdout);
            gracefulChild.stderr.on("data", onStderr);
            gracefulChild.on("exit", onExit);
        });

        // Pipe remaining child output for visibility
        gracefulChild.stdout.on("data", (chunk) => process.stdout.write(chunk));
        gracefulChild.stderr.on("data", (chunk) => process.stderr.write(chunk));

        signal.throwIfAborted();

        const gracefulCompletionPromise = waitForJobCompletion(
            queueEvents,
            gracefulBullJobId,
            60000,
            signal,
            csvImportQueue
        );

        await csvImportQueue.add(
            "csv-import",
            {
                jobId: gracefulDbJob._id.toString()
            },
            {
                jobId: gracefulBullJobId,
                attempts: 1
            }
        );

        const gracefulBatchMsg = await waitForChildMessage(
            gracefulChild,
            "batch-persisted",
            30000
        );
        assert.strictEqual(gracefulBatchMsg.count, 500);
        console.log("[Test F] workerRunner.js persisted batch 1; sending SIGTERM...");

        gracefulChild.kill("SIGTERM");

        const [gracefulExitResult] = await Promise.all([
            gracefulExitPromise,
            gracefulCompletionPromise
        ]);
        gracefulWorkerProcess = null;

        assert.strictEqual(
            gracefulExitResult.code,
            0,
            `Expected workerRunner.js to exit with code 0, got code=${gracefulExitResult.code}, signal=${gracefulExitResult.signal}`
        );
        assert.strictEqual(gracefulExitResult.signal, null);

        const gracefulRecoveredJob = await Job.findById(gracefulDbJob._id);
        assert.ok(gracefulRecoveredJob);
        assert.strictEqual(gracefulRecoveredJob.status, "COMPLETED");
        assert.strictEqual(gracefulRecoveredJob.progress, 100);
        assert.strictEqual(gracefulRecoveredJob.checkpoint, 1002);
        assert.strictEqual(gracefulRecoveredJob.attempts, 1);
        assert.strictEqual(gracefulRecoveredJob.error, null);
        assert.deepStrictEqual(gracefulRecoveredJob.result, {
            totalRecords: 1002,
            validRecords: 1002,
            invalidRecords: 0
        });

        const gracefulRecordCount = await ImportedRecord.countDocuments({
            jobId: gracefulDbJob._id
        });
        assert.strictEqual(gracefulRecordCount, 1002);

        const gracefulDistinctIds = await ImportedRecord.distinct("id", {
            jobId: gracefulDbJob._id
        });
        assert.strictEqual(gracefulDistinctIds.length, 1002);

        const gracefulErrorCount = await ImportError.countDocuments({
            jobId: gracefulDbJob._id
        });
        assert.strictEqual(gracefulErrorCount, 0);

        console.log(
            `[PASS] Test F: exitCode=${gracefulExitResult.code}, ` +
            `status=${gracefulRecoveredJob.status}, ` +
            `checkpoint=${gracefulRecoveredJob.checkpoint}, ` +
            `records=${gracefulRecordCount}, ` +
            `distinctIds=${gracefulDistinctIds.length}`
        );
    }

    try {
        await executeTests();
    } finally {
        clearTimeout(globalTimer);

        try {
            if (fs.existsSync(LARGE_CSV_ABS_PATH)) {
                fs.unlinkSync(LARGE_CSV_ABS_PATH);
            }
        } catch (err) {
            console.error("Cleanup warning (CSV unlink):", err.message);
        }

        try {
            if (fs.existsSync(RETRY_CSV_ABS_PATH)) {
                fs.unlinkSync(RETRY_CSV_ABS_PATH);
            }
        } catch (err) {
            console.error("Cleanup warning (Retry CSV unlink):", err.message);
        }

        if (workerAProcess) {
            try {
                workerAProcess.child.kill("SIGKILL");
                await workerAProcess.exitPromise;
            } catch (_) {}
        }

        if (workerBProcess) {
            await stopChildWorker(
                workerBProcess.child,
                workerBProcess.exitPromise
            ).catch(() => {});
        }

        if (gracefulWorkerProcess) {
            try {
                if (
                    gracefulWorkerProcess.child.exitCode === null &&
                    gracefulWorkerProcess.child.signalCode === null
                ) {
                    gracefulWorkerProcess.child.kill("SIGKILL");
                    await gracefulWorkerProcess.exitPromise;
                }
            } catch (_) {}
        }

        const forceClose = signal.aborted;
        await queueEvents.close().catch(() => {});
        if (!mainWorkerClosed && worker) {
            await worker.close(forceClose).catch(() => {});
        }
        await csvImportQueue.close().catch(() => {});
        await connection.quit().catch(() => {});
        await mongoose.disconnect().catch(() => {});
    }
}

run()
    .then(() => {
        console.log("\nAll BSON-fix integration tests passed.");
        process.exit(0);
    })
    .catch((err) => {
        console.error("\nIntegration test failed:", err);
        process.exit(1);
    });
