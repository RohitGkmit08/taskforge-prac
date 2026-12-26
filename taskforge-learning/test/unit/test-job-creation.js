const assert = require("assert");

// Stub csvImport.queue.js before loading jobService so unit tests never open a Redis socket.
const queueModulePath = require.resolve("../../src/queues/csvImport.queue.js");
const stubQueue = {
    add: async () => ({ id: "1" }),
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
    const originalQueueAdd = csvImportQueue.add;
    const originalConsoleError = console.error;

    try {
        // 1. Missing type
        {
            const res = createMockRes();
            await jobController.createJob(
                { body: { payload: { filePath: "test/fixtures/sample.csv" } } },
                res
            );
            assert.strictEqual(res.statusCode, 400);
            assert.strictEqual(typeof res.body.message, "string");
            console.log("[PASS] 1. Missing type");
        }

        // 2. Non-string type
        for (const badType of [123, null, {}, ["CSV_IMPORT"], true]) {
            const res = createMockRes();
            await jobController.createJob(
                { body: { type: badType, payload: { filePath: "test/fixtures/sample.csv" } } },
                res
            );
            assert.strictEqual(res.statusCode, 400);
        }
        console.log("[PASS] 2. Non-string type");

        // 3. Unsupported type
        {
            const res = createMockRes();
            await jobController.createJob(
                { body: { type: "EMAIL_SEND", payload: { filePath: "test/fixtures/sample.csv" } } },
                res
            );
            assert.strictEqual(res.statusCode, 400);
            assert.ok(res.body.message.includes("Unsupported job type"));
            console.log("[PASS] 3. Unsupported type");
        }

        // 4. Missing payload
        {
            const res = createMockRes();
            await jobController.createJob(
                { body: { type: "CSV_IMPORT" } },
                res
            );
            assert.strictEqual(res.statusCode, 400);
            console.log("[PASS] 4. Missing payload");
        }

        // 5. Array payload
        {
            const res = createMockRes();
            await jobController.createJob(
                { body: { type: "CSV_IMPORT", payload: ["sample.csv"] } },
                res
            );
            assert.strictEqual(res.statusCode, 400);
            console.log("[PASS] 5. Array payload");
        }

        // 6. Missing filePath
        {
            const res = createMockRes();
            await jobController.createJob(
                { body: { type: "CSV_IMPORT", payload: {} } },
                res
            );
            assert.strictEqual(res.statusCode, 400);
            console.log("[PASS] 6. Missing filePath");
        }

        // 7. Non-string filePath
        for (const badPath of [123, null, {}, ["sample.csv"]]) {
            const res = createMockRes();
            await jobController.createJob(
                { body: { type: "CSV_IMPORT", payload: { filePath: badPath } } },
                res
            );
            assert.strictEqual(res.statusCode, 400);
        }
        console.log("[PASS] 7. Non-string filePath");

        // 8. Empty or whitespace-only filePath
        for (const blankPath of ["", "   ", "\t\n"]) {
            const res = createMockRes();
            await jobController.createJob(
                { body: { type: "CSV_IMPORT", payload: { filePath: blankPath } } },
                res
            );
            assert.strictEqual(res.statusCode, 400);
        }
        console.log("[PASS] 8. Empty or whitespace-only filePath");

        // 9. Successful job creation
        {
            const callOrder = [];
            const fakeJob = {
                _id: "6b2f5d202bf27adeb537c76c",
                type: "CSV_IMPORT",
                status: "QUEUED",
                payload: { filePath: "test/fixtures/sample.csv" }
            };

            Job.create = async (data) => {
                callOrder.push("Job.create");
                assert.strictEqual(data.type, "CSV_IMPORT");
                return fakeJob;
            };

            csvImportQueue.add = async (name, data, opts) => {
                callOrder.push("csvImportQueue.add");
                assert.strictEqual(name, "csv-import");
                assert.strictEqual(data.jobId, fakeJob._id);
                assert.strictEqual(opts.attempts, 3);
                return { id: "1" };
            };

            const res = createMockRes();
            await jobController.createJob(
                { body: { type: "CSV_IMPORT", payload: { filePath: "test/fixtures/sample.csv" } } },
                res
            );

            assert.deepStrictEqual(callOrder, ["Job.create", "csvImportQueue.add"]);
            assert.strictEqual(res.statusCode, 201);
            assert.strictEqual(res.body.job, fakeJob);
            assert.strictEqual(res.body.message, "a new job created");
            console.log("[PASS] 9. Successful job creation");
        }

        // 10. BullMQ submission failure after MongoDB Job creation
        {
            let saveCalled = false;
            const fakeJob = {
                _id: "6b2f5d202bf27adeb537c76d",
                type: "CSV_IMPORT",
                status: "QUEUED",
                error: null,
                async save() {
                    saveCalled = true;
                }
            };

            Job.create = async () => fakeJob;
            csvImportQueue.add = async () => {
                throw new Error("Redis connection refused");
            };

            const res = createMockRes();
            await jobController.createJob(
                { body: { type: "CSV_IMPORT", payload: { filePath: "test/fixtures/sample.csv" } } },
                res
            );

            assert.strictEqual(saveCalled, true);
            assert.strictEqual(fakeJob.status, "FAILED");
            assert.ok(fakeJob.error.includes("Redis connection refused"));
            assert.strictEqual(res.statusCode, 500);
            assert.deepStrictEqual(res.body, { message: "Failed to create job" });
            console.log("[PASS] 10. BullMQ submission failure compensation");
        }

        // 11. Failure to persist FAILED status after queue submission failure
        {
            const loggedErrors = [];
            const fakeJob = {
                _id: "6b2f5d202bf27adeb537c76e",
                type: "CSV_IMPORT",
                status: "QUEUED",
                error: null,
                async save() {
                    throw new Error("MongoDB write timeout");
                }
            };

            Job.create = async () => fakeJob;
            csvImportQueue.add = async () => {
                throw new Error("BullMQ enqueue timeout");
            };
            console.error = (...args) => {
                loggedErrors.push(args);
            };

            let caughtError = null;
            try {
                await jobService.createJob({
                    type: "CSV_IMPORT",
                    payload: { filePath: "test/fixtures/sample.csv" }
                });
            } catch (err) {
                caughtError = err;
            }

            assert.ok(caughtError);
            assert.strictEqual(caughtError.message, "BullMQ enqueue timeout");
            assert.strictEqual(loggedErrors.length, 1);
            assert.ok(String(loggedErrors[0][0]).includes("Failed to mark job"));
            console.log("[PASS] 11. Secondary save failure logged and primary queue error preserved");
        }
    } finally {
        Job.create = originalJobCreate;
        csvImportQueue.add = originalQueueAdd;
        console.error = originalConsoleError;
        await csvImportQueue.close().catch(() => {});
    }
}

runTests().catch((err) => {
    console.error("Test failed:", err);
    process.exit(1);
});
