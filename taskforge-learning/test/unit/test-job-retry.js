const assert = require("assert");

// Stub csvImport.queue.js before loading jobService so unit tests never open a Redis socket.
const queueModulePath = require.resolve("../../src/queues/csvImport.queue.js");
const stubQueue = {
    add: async () => ({ id: "1" }),
    getJob: async () => null,
    close: async () => {}
};
require.cache[queueModulePath] = {
    id: queueModulePath,
    filename: queueModulePath,
    loaded: true,
    exports: stubQueue
};

const Job = require("../../src/models/Job.js");
const csvImportQueue = require("../../src/queues/csvImport.queue.js");
const jobService = require("../../src/services/jobService.js");
const jobController = require("../../src/controllers/jobController.js");

function createMockRes() {
    return {
        statusCode: null,
        body: null,
        status(code) {
            this.statusCode = code;
            return this;
        },
        json(payload) {
            this.body = payload;
            return this;
        }
    };
}

async function runTests() {
    const originalJobCreate = Job.create;
    const originalJobFindById = Job.findById;
    const originalJobFindOneAndUpdate = Job.findOneAndUpdate;
    const originalJobUpdateOne = Job.updateOne;
    const originalQueueAdd = csvImportQueue.add;
    const originalQueueGetJob = csvImportQueue.getJob;
    const originalConsoleError = console.error;

    const validId = "6b2f5d202bf27adeb537c76c";

    try {
        // 1. Automatic retry configuration & custom BullMQ jobId preserved on createJob
        {
            const fakeJob = {
                _id: { toString: () => validId },
                type: "CSV_IMPORT",
                status: "QUEUED",
                payload: { filePath: "test/fixtures/sample.csv" }
            };
            let capturedAddArgs = null;

            Job.create = async () => fakeJob;
            csvImportQueue.add = async (name, data, opts) => {
                capturedAddArgs = { name, data, opts };
                return { id: validId };
            };

            await jobService.createJob({
                type: "CSV_IMPORT",
                payload: { filePath: "test/fixtures/sample.csv" }
            });

            assert.strictEqual(capturedAddArgs.name, "csv-import");
            assert.strictEqual(capturedAddArgs.data.jobId, validId);
            assert.strictEqual(capturedAddArgs.opts.jobId, validId);
            assert.strictEqual(capturedAddArgs.opts.attempts, 3);
            assert.deepStrictEqual(capturedAddArgs.opts.backoff, {
                type: "fixed",
                delay: 2000
            });
            console.log("[PASS] 1. createJob sets custom jobId and preserves automatic retry config");
        }

        // 2. Successful manual retry & manualRetryCount increment (attempts reset before bullJob.retry)
        {
            const events = [];
            let updateCalls = [];
            const preRetryDoc = {
                _id: validId,
                status: "FAILED",
                checkpoint: 2500,
                attempts: 3,
                error: "Previous failure",
                manualRetryCount: 1,
                retryInProgress: false
            };
            const updatedDoc = {
                _id: validId,
                status: "QUEUED",
                checkpoint: 2500,
                attempts: 0,
                manualRetryCount: 2,
                error: null,
                retryInProgress: false
            };

            Job.findOneAndUpdate = async (filter, update) => {
                updateCalls.push({ filter, update });
                if (updateCalls.length === 1) {
                    events.push("lock+reset");
                    assert.strictEqual(filter._id, validId);
                    assert.strictEqual(filter.status, "FAILED");
                    assert.deepStrictEqual(filter.manualRetryCount, { $lt: 3 });
                    assert.deepStrictEqual(filter.retryInProgress, { $ne: true });
                    assert.strictEqual(filter.pendingRetryToken, null);
                    assert.strictEqual(update.$set.retryInProgress, true);
                    assert.strictEqual(typeof update.$set.pendingRetryToken, "string");
                    assert.strictEqual(update.$set.attempts, 0);
                    assert.strictEqual(update.$set.error, null);
                    return preRetryDoc;
                }
                events.push("finalize");
                assert.strictEqual(filter._id, validId);
                assert.strictEqual(filter.status, "FAILED");
                assert.strictEqual(typeof filter.pendingRetryToken, "string");
                assert.strictEqual(update.$set.status, "QUEUED");
                assert.strictEqual(update.$set.retryInProgress, false);
                assert.strictEqual(update.$set.pendingRetryToken, null);
                assert.deepStrictEqual(update.$inc, { manualRetryCount: 1 });
                return updatedDoc;
            };

            csvImportQueue.getJob = async (id) => {
                assert.strictEqual(id, validId);
                return {
                    id: validId,
                    async getState() {
                        return "failed";
                    },
                    async retry(state, opts) {
                        events.push({ retry: { state, opts } });
                    }
                };
            };

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);

            assert.strictEqual(res.statusCode, 200);
            assert.strictEqual(res.body.job.manualRetryCount, 2);
            assert.strictEqual(res.body.job.checkpoint, 2500);
            assert.strictEqual(events[0], "lock+reset");
            assert.deepStrictEqual(events[1], {
                retry: {
                    state: "failed",
                    opts: { resetAttemptsMade: true, resetAttemptsStarted: true }
                }
            });
            assert.strictEqual(events[2], "finalize");
            console.log("[PASS] 2. Successful manual retry resets attempts before BullMQ retry and increments manualRetryCount");
        }

        // 3. Invalid ObjectId returns 400
        {
            const res = createMockRes();
            await jobController.retryJob({ params: { id: "bad-id" } }, res);
            assert.strictEqual(res.statusCode, 400);
            assert.deepStrictEqual(res.body, { message: "Invalid job id" });
            console.log("[PASS] 3. Invalid ObjectId returns 400");
        }

        // 4. Missing job returns 404
        {
            Job.findOneAndUpdate = async () => null;
            Job.findById = async () => null;

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            assert.strictEqual(res.statusCode, 404);
            assert.deepStrictEqual(res.body, { message: "Job not found" });
            console.log("[PASS] 4. Missing job returns 404");
        }

        // 5. Non-FAILED job returns 409
        for (const nonFailedStatus of ["QUEUED", "PROCESSING", "COMPLETED"]) {
            Job.findOneAndUpdate = async () => null;
            Job.findById = async () => ({
                _id: validId,
                status: nonFailedStatus,
                manualRetryCount: 0,
                retryInProgress: false
            });

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            assert.strictEqual(res.statusCode, 409);
            assert.strictEqual(res.body.message, "Only FAILED jobs can be retried");
        }
        console.log("[PASS] 5. Non-FAILED jobs return 409");

        // 6. Manual retry limit exhausted returns 409
        {
            Job.findOneAndUpdate = async () => null;
            Job.findById = async () => ({
                _id: validId,
                status: "FAILED",
                manualRetryCount: 3,
                retryInProgress: false
            });

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            assert.strictEqual(res.statusCode, 409);
            assert.strictEqual(res.body.message, "Manual retry limit exhausted");
            console.log("[PASS] 6. Manual retry limit exhausted returns 409");
        }

        // 7. Concurrent retry requests: second request gets 409
        {
            let lockAcquired = false;
            Job.findOneAndUpdate = async (filter, update) => {
                if (!lockAcquired && update.$set.retryInProgress === true) {
                    lockAcquired = true;
                    return { _id: validId, status: "FAILED", manualRetryCount: 0, retryInProgress: true };
                }
                if (update.$set.retryInProgress === true) {
                    return null;
                }
                return { _id: validId, status: "QUEUED", manualRetryCount: 1, retryInProgress: false };
            };
            Job.findById = async () => ({
                _id: validId,
                status: "FAILED",
                manualRetryCount: 0,
                retryInProgress: true
            });
            csvImportQueue.getJob = async () => ({
                async getState() { return "failed"; },
                async retry() {
                    await new Promise((r) => setTimeout(r, 20));
                }
            });

            const res1 = createMockRes();
            const res2 = createMockRes();
            await Promise.all([
                jobController.retryJob({ params: { id: validId } }, res1),
                jobController.retryJob({ params: { id: validId } }, res2)
            ]);

            const statuses = [res1.statusCode, res2.statusCode].sort();
            assert.deepStrictEqual(statuses, [200, 409]);
            console.log("[PASS] 7. Concurrent retry requests blocked with 409");
        }

        // 8. Missing BullMQ job for legacy MongoDB record restores pre-retry state and returns 409
        {
            let stateRestored = false;
            Job.findOneAndUpdate = async (filter, update) => ({
                _id: validId,
                status: "FAILED",
                attempts: 3,
                error: "Old error",
                manualRetryCount: 0,
                retryInProgress: false,
                pendingRetryToken: update.$set.pendingRetryToken
            });
            Job.updateOne = async (filter, update) => {
                assert.strictEqual(filter._id, validId);
                assert.strictEqual(filter.status, "FAILED");
                assert.strictEqual(typeof filter.pendingRetryToken, "string");
                assert.deepStrictEqual(update, {
                    $set: {
                        attempts: 3,
                        error: "Old error",
                        retryInProgress: false,
                        pendingRetryToken: null
                    }
                });
                stateRestored = true;
                return { matchedCount: 1 };
            };
            csvImportQueue.getJob = async () => null;

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            assert.strictEqual(stateRestored, true);
            assert.strictEqual(res.statusCode, 409);
            assert.ok(res.body.message.includes("legacy"));
            console.log("[PASS] 8. Missing BullMQ job for legacy record restores state and returns 409");
        }

        // 9. Definite BullMQ retry failure (reconciles as still 'failed' with token intact) restores attempts/error and returns 500
        {
            let stateRestored = false;
            let capturedToken = null;
            Job.findOneAndUpdate = async (filter, update) => {
                capturedToken = update.$set.pendingRetryToken;
                return {
                    _id: validId,
                    status: "FAILED",
                    attempts: 3,
                    error: "Original queue/processing error",
                    manualRetryCount: 1,
                    retryInProgress: false
                };
            };
            Job.findById = async () => ({
                _id: validId,
                status: "FAILED",
                attempts: 0,
                manualRetryCount: 1,
                pendingRetryToken: capturedToken
            });
            Job.updateOne = async (filter, update) => {
                assert.deepStrictEqual(update, {
                    $set: {
                        attempts: 3,
                        error: "Original queue/processing error",
                        retryInProgress: false,
                        pendingRetryToken: null
                    }
                });
                stateRestored = true;
                return { matchedCount: 1 };
            };
            csvImportQueue.getJob = async () => ({
                async getState() { return "failed"; },
                async retry() {
                    throw new Error("Redis EVALSHA failed");
                }
            });

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            assert.strictEqual(stateRestored, true);
            assert.strictEqual(res.statusCode, 500);
            assert.deepStrictEqual(res.body, { message: "Failed to retry job" });
            console.log("[PASS] 9. Definite BullMQ retry failure restores pre-retry state and returns 500");
        }

        // 10. MongoDB update failure after BullMQ retry succeeds logs critical error and returns 500
        {
            const loggedErrors = [];
            let callCount = 0;
            Job.findOneAndUpdate = async () => {
                callCount++;
                if (callCount === 1) {
                    return { _id: validId, status: "FAILED", attempts: 3, error: "err", manualRetryCount: 0 };
                }
                throw new Error("MongoDB primary stepped down");
            };
            csvImportQueue.getJob = async () => ({
                async getState() { return "failed"; },
                async retry() {}
            });
            console.error = (...args) => {
                loggedErrors.push(args);
            };

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            console.error = originalConsoleError;

            assert.strictEqual(res.statusCode, 500);
            assert.strictEqual(loggedErrors.length, 1);
            assert.ok(String(loggedErrors[0][0]).includes("CRITICAL"));
            console.log("[PASS] 10. MongoDB post-retry failure logs critical error and returns 500");
        }

        // 11. Missing MongoDB document after BullMQ retry succeeds logs critical error and returns 500
        {
            const loggedErrors = [];
            let callCount = 0;
            Job.findOneAndUpdate = async () => {
                callCount++;
                if (callCount === 1) {
                    return { _id: validId, status: "FAILED", attempts: 3, error: "err", manualRetryCount: 0 };
                }
                return null;
            };
            Job.findById = async () => null;
            csvImportQueue.getJob = async () => ({
                async getState() { return "failed"; },
                async retry() {}
            });
            console.error = (...args) => {
                loggedErrors.push(args);
            };

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            console.error = originalConsoleError;

            assert.strictEqual(res.statusCode, 500);
            assert.deepStrictEqual(res.body, { message: "Failed to retry job" });
            assert.ok(loggedErrors.some((args) => String(args[0]).includes("CRITICAL")));
            console.log("[PASS] 11. Missing MongoDB document after BullMQ retry returns 500");
        }

        // 12. Ambiguous Redis error where BullMQ actually scheduled the job ('waiting') reconciles to 200
        {
            let stateRestored = false;
            let getStateCalls = 0;
            Job.findOneAndUpdate = async (filter, update) => {
                if (update.$set.retryInProgress === true) {
                    return { _id: validId, status: "FAILED", attempts: 3, error: "old", manualRetryCount: 0 };
                }
                return {
                    _id: validId,
                    status: "QUEUED",
                    attempts: 0,
                    manualRetryCount: 1,
                    retryInProgress: false,
                    pendingRetryToken: null
                };
            };
            Job.updateOne = async () => {
                stateRestored = true;
            };
            csvImportQueue.getJob = async () => ({
                async getState() {
                    getStateCalls++;
                    return getStateCalls === 1 ? "failed" : "waiting";
                },
                async retry() {
                    throw new Error("Connection closed before ack");
                }
            });

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            assert.strictEqual(stateRestored, false);
            assert.strictEqual(res.statusCode, 200);
            assert.strictEqual(res.body.job.manualRetryCount, 1);
            console.log("[PASS] 12. Ambiguous Redis ack failure reconciles when BullMQ state is waiting");
        }

        // 13. Ambiguous Redis error where reconciliation also fails does NOT restore old attempts and returns 500
        {
            let stateRestored = false;
            const loggedErrors = [];
            let getStateCalls = 0;
            Job.findOneAndUpdate = async () => ({
                _id: validId,
                status: "FAILED",
                attempts: 3,
                error: "old",
                manualRetryCount: 0
            });
            Job.updateOne = async () => {
                stateRestored = true;
            };
            csvImportQueue.getJob = async () => ({
                async getState() {
                    getStateCalls++;
                    if (getStateCalls === 1) return "failed";
                    throw new Error("Redis still unreachable");
                },
                async retry() {
                    throw new Error("Lost Redis ack");
                }
            });
            console.error = (...args) => {
                loggedErrors.push(args);
            };

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            console.error = originalConsoleError;

            assert.strictEqual(stateRestored, false);
            assert.strictEqual(res.statusCode, 500);
            assert.ok(loggedErrors.some((args) => String(args[0]).includes("CRITICAL: Ambiguous")));
            console.log("[PASS] 13. Failed reconciliation preserves pendingRetryToken, does not restore old attempts, returns 500");
        }

        // 14. Fast worker already consumed pendingRetryToken: API does not increment manualRetryCount twice
        {
            let incCalls = 0;
            Job.findOneAndUpdate = async (filter, update) => {
                if (update.$set.retryInProgress === true) {
                    return { _id: validId, status: "FAILED", attempts: 3, error: "old", manualRetryCount: 0 };
                }
                if (update.$inc) {
                    incCalls++;
                    return null; // Worker already consumed pendingRetryToken
                }
                return {
                    _id: validId,
                    status: "PROCESSING",
                    attempts: 1,
                    manualRetryCount: 1,
                    retryInProgress: false,
                    pendingRetryToken: null
                };
            };
            Job.findById = async () => ({
                _id: validId,
                status: "PROCESSING",
                attempts: 1,
                manualRetryCount: 1,
                retryInProgress: true,
                pendingRetryToken: null
            });
            csvImportQueue.getJob = async () => ({
                async getState() { return "failed"; },
                async retry() {}
            });

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            assert.strictEqual(res.statusCode, 200);
            assert.strictEqual(res.body.job.manualRetryCount, 1);
            assert.strictEqual(res.body.job.status, "PROCESSING");
            console.log("[PASS] 14. Fast worker token consumption prevents double manualRetryCount increment");
        }

        // 15. Retry executes & exhausts all attempts before reconciliation: BullMQ='failed' but token already null
        {
            let stateRestored = false;
            Job.findOneAndUpdate = async (filter, update) => {
                if (update.$set.retryInProgress === true) {
                    return { _id: validId, status: "FAILED", attempts: 3, error: "old", manualRetryCount: 0 };
                }
                return {
                    _id: validId,
                    status: "FAILED",
                    attempts: 3,
                    manualRetryCount: 1,
                    retryInProgress: false,
                    pendingRetryToken: null
                };
            };
            Job.findById = async () => ({
                _id: validId,
                status: "FAILED",
                attempts: 3,
                manualRetryCount: 1,
                retryInProgress: true,
                pendingRetryToken: null
            });
            Job.updateOne = async () => {
                stateRestored = true;
                return { matchedCount: 1 };
            };
            csvImportQueue.getJob = async () => ({
                async getState() {
                    return "failed";
                },
                async retry() {
                    throw new Error("Lost ack after worker already ran and failed");
                }
            });

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            assert.strictEqual(stateRestored, false);
            assert.strictEqual(res.statusCode, 200);
            assert.strictEqual(res.body.job.manualRetryCount, 1);
            assert.strictEqual(res.body.job.attempts, 3);
            console.log("[PASS] 15. BullMQ='failed' with consumed token does not restore old attempts");
        }

        // 16. Restoration fails due to MongoDB unavailability -> reconciliation fails (500)
        {
            const loggedErrors = [];
            let capturedToken = null;
            Job.findOneAndUpdate = async (filter, update) => {
                capturedToken = update.$set.pendingRetryToken;
                return { _id: validId, status: "FAILED", attempts: 3, error: "old", manualRetryCount: 0 };
            };
            Job.findById = async () => ({
                _id: validId,
                status: "FAILED",
                attempts: 0,
                manualRetryCount: 0,
                pendingRetryToken: capturedToken
            });
            Job.updateOne = async () => {
                throw new Error("MongoDB unavailable during restore");
            };
            csvImportQueue.getJob = async () => ({
                async getState() { return "failed"; },
                async retry() {
                    throw new Error("Redis retry error");
                }
            });
            console.error = (...args) => {
                loggedErrors.push(args);
            };

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            console.error = originalConsoleError;

            assert.strictEqual(res.statusCode, 500);
            assert.ok(loggedErrors.some((args) => String(args[0]).includes("Failed to restore pre-retry state")));
            assert.ok(loggedErrors.some((args) => String(args[0]).includes("CRITICAL: Ambiguous")));
            console.log("[PASS] 16. Restoration failure is observable and does not report success");
        }

        // 17. Restoration finds no matching token (matchedCount: 0) because worker consumed it concurrently
        {
            let capturedToken = null;
            let findByIdCalls = 0;
            Job.findOneAndUpdate = async (filter, update) => {
                if (update.$set.retryInProgress === true) {
                    capturedToken = update.$set.pendingRetryToken;
                    return { _id: validId, status: "FAILED", attempts: 3, error: "old", manualRetryCount: 0 };
                }
                return {
                    _id: validId,
                    status: "FAILED",
                    attempts: 3,
                    manualRetryCount: 1,
                    retryInProgress: false,
                    pendingRetryToken: null
                };
            };
            Job.findById = async () => {
                findByIdCalls++;
                if (findByIdCalls === 1) {
                    return {
                        _id: validId,
                        status: "FAILED",
                        attempts: 0,
                        manualRetryCount: 0,
                        pendingRetryToken: capturedToken
                    };
                }
                return {
                    _id: validId,
                    status: "FAILED",
                    attempts: 3,
                    manualRetryCount: 1,
                    retryInProgress: true,
                    pendingRetryToken: null
                };
            };
            Job.updateOne = async () => ({ matchedCount: 0 });
            csvImportQueue.getJob = async () => ({
                async getState() { return "failed"; },
                async retry() {
                    throw new Error("Lost ack");
                }
            });

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            assert.strictEqual(res.statusCode, 200);
            assert.strictEqual(res.body.job.manualRetryCount, 1);
            console.log("[PASS] 17. Concurrent worker token consumption during restore reconciles cleanly");
        }

        // 18. Reconciliation cannot establish outcome (unexpected BullMQ state) preserves pending state and returns 500
        {
            let stateRestored = false;
            const loggedErrors = [];
            let getStateCalls = 0;
            Job.findOneAndUpdate = async () => ({
                _id: validId,
                status: "FAILED",
                attempts: 3,
                error: "old",
                manualRetryCount: 0
            });
            Job.updateOne = async () => {
                stateRestored = true;
                return { matchedCount: 1 };
            };
            csvImportQueue.getJob = async () => ({
                async getState() {
                    getStateCalls++;
                    return getStateCalls === 1 ? "failed" : "unknown";
                },
                async retry() {
                    throw new Error("Lost ack");
                }
            });
            console.error = (...args) => {
                loggedErrors.push(args);
            };

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            console.error = originalConsoleError;

            assert.strictEqual(stateRestored, false);
            assert.strictEqual(res.statusCode, 500);
            assert.ok(loggedErrors.some((args) => String(args[0]).includes("CRITICAL: Ambiguous")));
            console.log("[PASS] 18. Unresolvable reconciliation preserves pending state and returns 500");
        }

        // 19. Stale cleanup from Retry A does not clear Retry B's newer lock/token
        {
            const retryBState = {
                _id: validId,
                status: "FAILED",
                attempts: 0,
                manualRetryCount: 1,
                retryInProgress: true,
                pendingRetryToken: "retry-B-token"
            };
            let cleanupFilterChecked = false;
            let findByIdCalls = 0;

            Job.findOneAndUpdate = async (filter, update) => {
                if (update.$set.retryInProgress === true) {
                    return { _id: validId, status: "FAILED", attempts: 3, error: "old", manualRetryCount: 0 };
                }
                if (update.$inc) {
                    return null; // Worker already consumed Retry A's token
                }
                // Stale cleanup must be conditional on pendingRetryToken: null, retryInProgress: true, and generation
                assert.deepStrictEqual(filter, {
                    _id: validId,
                    pendingRetryToken: null,
                    retryInProgress: true,
                    manualRetryCount: 1
                });
                assert.deepStrictEqual(update, { $set: { retryInProgress: false } });
                cleanupFilterChecked = true;
                return null; // 0 match because Retry B already set pendingRetryToken: "retry-B-token"
            };
            Job.findById = async () => {
                findByIdCalls++;
                if (findByIdCalls === 1) {
                    return {
                        _id: validId,
                        status: "FAILED",
                        attempts: 3,
                        manualRetryCount: 1,
                        retryInProgress: true,
                        pendingRetryToken: null
                    };
                }
                return retryBState;
            };
            csvImportQueue.getJob = async () => ({
                async getState() { return "failed"; },
                async retry() {}
            });

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            assert.strictEqual(cleanupFilterChecked, true);
            assert.strictEqual(res.statusCode, 200);
            assert.strictEqual(res.body.job.retryInProgress, true);
            assert.strictEqual(res.body.job.pendingRetryToken, "retry-B-token");
            console.log("[PASS] 19. Stale cleanup preserves newer retry lock and non-null token");
        }

        // 20. ABA race: Retry A stale cleanup runs after Retry B's token was ALREADY consumed (manualRetryCount: 2)
        {
            const retryBConsumedState = {
                _id: validId,
                status: "PROCESSING",
                attempts: 1,
                manualRetryCount: 2,
                retryInProgress: true,
                pendingRetryToken: null
            };
            let cleanupFilterChecked = false;
            let findByIdCalls = 0;

            Job.findOneAndUpdate = async (filter, update) => {
                if (update.$set.retryInProgress === true) {
                    return { _id: validId, status: "FAILED", attempts: 3, error: "old", manualRetryCount: 0 };
                }
                if (update.$inc) {
                    return null; // Worker already consumed Retry A's token
                }
                assert.deepStrictEqual(filter, {
                    _id: validId,
                    pendingRetryToken: null,
                    retryInProgress: true,
                    manualRetryCount: 1
                });
                assert.deepStrictEqual(update, { $set: { retryInProgress: false } });
                cleanupFilterChecked = true;
                return null; // 0 match because manualRetryCount is now 2, not 1
            };
            Job.findById = async () => {
                findByIdCalls++;
                if (findByIdCalls === 1) {
                    return {
                        _id: validId,
                        status: "FAILED",
                        attempts: 3,
                        manualRetryCount: 1,
                        retryInProgress: true,
                        pendingRetryToken: null
                    };
                }
                return retryBConsumedState;
            };
            csvImportQueue.getJob = async () => ({
                async getState() { return "failed"; },
                async retry() {}
            });

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            assert.strictEqual(cleanupFilterChecked, true);
            assert.strictEqual(res.statusCode, 200);
            assert.strictEqual(res.body.job.retryInProgress, true);
            assert.strictEqual(res.body.job.manualRetryCount, 2);
            console.log("[PASS] 20. ABA race: stale cleanup does not clear newer consumed retry lock");
        }

        // 21. Same-generation cleanup clears retryInProgress: false when manualRetryCount matches
        {
            let cleanupFilterChecked = false;
            Job.findOneAndUpdate = async (filter, update) => {
                if (update.$set.retryInProgress === true) {
                    return { _id: validId, status: "FAILED", attempts: 3, error: "old", manualRetryCount: 0 };
                }
                if (update.$inc) {
                    return null;
                }
                assert.deepStrictEqual(filter, {
                    _id: validId,
                    pendingRetryToken: null,
                    retryInProgress: true,
                    manualRetryCount: 1
                });
                cleanupFilterChecked = true;
                return {
                    _id: validId,
                    status: "PROCESSING",
                    attempts: 1,
                    manualRetryCount: 1,
                    retryInProgress: false,
                    pendingRetryToken: null
                };
            };
            Job.findById = async () => ({
                _id: validId,
                status: "PROCESSING",
                attempts: 1,
                manualRetryCount: 1,
                retryInProgress: true,
                pendingRetryToken: null
            });
            csvImportQueue.getJob = async () => ({
                async getState() { return "failed"; },
                async retry() {}
            });

            const res = createMockRes();
            await jobController.retryJob({ params: { id: validId } }, res);
            assert.strictEqual(cleanupFilterChecked, true);
            assert.strictEqual(res.statusCode, 200);
            assert.strictEqual(res.body.job.retryInProgress, false);
            assert.strictEqual(res.body.job.manualRetryCount, 1);
            console.log("[PASS] 21. Same-generation cleanup clears retryInProgress: false");
        }
    } finally {
        Job.create = originalJobCreate;
        Job.findById = originalJobFindById;
        Job.findOneAndUpdate = originalJobFindOneAndUpdate;
        Job.updateOne = originalJobUpdateOne;
        csvImportQueue.add = originalQueueAdd;
        csvImportQueue.getJob = originalQueueGetJob;
        console.error = originalConsoleError;
    }
}

runTests().catch((err) => {
    console.error("Test failed:", err);
    process.exit(1);
});
