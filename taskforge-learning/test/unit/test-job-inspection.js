const assert = require("assert");

// Stub csvImport.queue.js before loading jobService so unit tests never open a Redis socket.
const queueModulePath = require.resolve("../../src/queues/csvImport.queue.js");
require.cache[queueModulePath] = {
    id: queueModulePath,
    filename: queueModulePath,
    loaded: true,
    exports: {
        add: async () => ({ id: "1" }),
        close: async () => {}
    }
};

const Job = require("../../src/models/Job.js");
const ImportError = require("../../src/models/ImportError.js");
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

function createQueryChain(rows, capture = {}) {
    const chain = {
        select(arg) {
            capture.select = arg;
            return chain;
        },
        sort(arg) {
            capture.sort = arg;
            return chain;
        },
        skip(arg) {
            capture.skip = arg;
            return chain;
        },
        limit(arg) {
            capture.limit = arg;
            return chain;
        },
        async lean() {
            capture.lean = true;
            return rows;
        }
    };
    return chain;
}

async function runTests() {
    const originalJobFind = Job.find;
    const originalJobCount = Job.countDocuments;
    const originalJobExists = Job.exists;
    const originalErrorFind = ImportError.find;
    const originalErrorCount = ImportError.countDocuments;

    try {
        // ==========================================
        // GET /jobs
        // ==========================================

        // 1. Default pagination, sort order, and payload/__v exclusion
        {
            const capture = {};
            const sampleJobs = [
                { _id: "job2", type: "CSV_IMPORT", status: "COMPLETED" },
                { _id: "job1", type: "CSV_IMPORT", status: "QUEUED" }
            ];

            Job.find = (filter) => {
                capture.filter = filter;
                return createQueryChain(sampleJobs, capture);
            };
            Job.countDocuments = async (filter) => {
                capture.countFilter = filter;
                return 42;
            };

            const res = createMockRes();
            await jobController.listJobs({ query: {} }, res);

            assert.strictEqual(res.statusCode, 200);
            assert.deepStrictEqual(capture.filter, {});
            assert.deepStrictEqual(capture.countFilter, {});
            assert.strictEqual(capture.select, "-payload -__v");
            assert.deepStrictEqual(capture.sort, { createdAt: -1, _id: -1 });
            assert.strictEqual(capture.skip, 0);
            assert.strictEqual(capture.limit, 20);
            assert.strictEqual(capture.lean, true);
            assert.strictEqual(res.body.jobs.length, 2);
            assert.strictEqual("payload" in res.body.jobs[0], false);
            assert.deepStrictEqual(res.body.pagination, {
                page: 1,
                limit: 20,
                total: 42,
                totalPages: 3
            });
            console.log("[PASS] GET /jobs: default pagination, sorting, and field exclusion");
        }

        // 2. Explicit page, limit, and combined status + type filters
        {
            const capture = {};
            Job.find = (filter) => {
                capture.filter = filter;
                return createQueryChain([], capture);
            };
            Job.countDocuments = async (filter) => {
                capture.countFilter = filter;
                return 25;
            };

            const res = createMockRes();
            await jobController.listJobs(
                { query: { page: "2", limit: "10", status: "FAILED", type: "CSV_IMPORT" } },
                res
            );

            assert.strictEqual(res.statusCode, 200);
            assert.deepStrictEqual(capture.filter, { status: "FAILED", type: "CSV_IMPORT" });
            assert.deepStrictEqual(capture.countFilter, { status: "FAILED", type: "CSV_IMPORT" });
            assert.strictEqual(capture.skip, 10);
            assert.strictEqual(capture.limit, 10);
            assert.deepStrictEqual(res.body.pagination, {
                page: 2,
                limit: 10,
                total: 25,
                totalPages: 3
            });
            console.log("[PASS] GET /jobs: explicit pagination and combined filters");
        }

        // 3. Status filter alone and type filter alone
        {
            const capture = {};
            Job.find = (filter) => {
                capture.filter = filter;
                return createQueryChain([], capture);
            };
            Job.countDocuments = async () => 0;

            let res = createMockRes();
            await jobController.listJobs({ query: { status: "PROCESSING" } }, res);
            assert.strictEqual(res.statusCode, 200);
            assert.deepStrictEqual(capture.filter, { status: "PROCESSING" });

            res = createMockRes();
            await jobController.listJobs({ query: { type: "CSV_IMPORT" } }, res);
            assert.strictEqual(res.statusCode, 200);
            assert.deepStrictEqual(capture.filter, { type: "CSV_IMPORT" });
            assert.deepStrictEqual(res.body, {
                jobs: [],
                pagination: { page: 1, limit: 20, total: 0, totalPages: 0 }
            });
            console.log("[PASS] GET /jobs: individual filters and empty results");
        }

        // 4. Invalid query parameters return 400
        const invalidJobQueries = [
            { page: "0" },
            { page: "-1" },
            { page: "1.5" },
            { page: " 2 " },
            { page: "1e2" },
            { page: "+2" },
            { page: "9007199254740991", limit: "100" },
            { page: "abc" },
            { page: ["1", "2"] },
            { limit: "0" },
            { limit: " 10 " },
            { limit: "101" },
            { limit: "abc" },
            { limit: ["10"] },
            { status: "UNKNOWN" },
            { status: ["QUEUED"] },
            { type: "OTHER_TYPE" },
            { type: ["CSV_IMPORT"] }
        ];

        for (const query of invalidJobQueries) {
            const res = createMockRes();
            await jobController.listJobs({ query }, res);
            assert.strictEqual(res.statusCode, 400, `Expected 400 for query ${JSON.stringify(query)}`);
            assert.strictEqual(typeof res.body.message, "string");
        }
        console.log("[PASS] GET /jobs: invalid query parameters return 400");

        // 5. Database/service error returns 500 JSON
        {
            Job.find = () => {
                throw new Error("MongoDB read failure");
            };
            const res = createMockRes();
            await jobController.listJobs({ query: {} }, res);
            assert.strictEqual(res.statusCode, 500);
            assert.deepStrictEqual(res.body, { message: "Failed to fetch jobs" });
            console.log("[PASS] GET /jobs: database error returns 500 JSON");
        }

        // ==========================================
        // GET /jobs/:id/errors
        // ==========================================
        const validId = "6b2f5d202bf27adeb537c76c";

        // 6. Default pagination and ascending rowNumber sort
        {
            const capture = {};
            const sampleErrors = [
                { _id: "e1", jobId: validId, rowNumber: 2, originalData: {}, error: "Name is required" },
                { _id: "e2", jobId: validId, rowNumber: 4, originalData: {}, error: "Invalid email format" }
            ];

            Job.exists = async (filter) => {
                capture.existsFilter = filter;
                return { _id: validId };
            };
            ImportError.find = (filter) => {
                capture.filter = filter;
                return createQueryChain(sampleErrors, capture);
            };
            ImportError.countDocuments = async (filter) => {
                capture.countFilter = filter;
                return 2;
            };

            const res = createMockRes();
            await jobController.getJobErrors({ params: { id: validId }, query: {} }, res);

            assert.strictEqual(res.statusCode, 200);
            assert.deepStrictEqual(capture.existsFilter, { _id: validId });
            assert.deepStrictEqual(capture.filter, { jobId: validId });
            assert.strictEqual(capture.select, "-__v");
            assert.deepStrictEqual(capture.sort, { rowNumber: 1 });
            assert.strictEqual(capture.skip, 0);
            assert.strictEqual(capture.limit, 50);
            assert.strictEqual(capture.lean, true);
            assert.strictEqual(res.body.jobId, validId);
            assert.strictEqual(res.body.errors.length, 2);
            assert.deepStrictEqual(res.body.pagination, {
                page: 1,
                limit: 50,
                total: 2,
                totalPages: 1
            });
            console.log("[PASS] GET /jobs/:id/errors: default pagination and rowNumber sort");
        }

        // 7. Explicit page and limit + empty results
        {
            const capture = {};
            Job.exists = async () => ({ _id: validId });
            ImportError.find = (filter) => {
                capture.filter = filter;
                return createQueryChain([], capture);
            };
            ImportError.countDocuments = async () => 0;

            const res = createMockRes();
            await jobController.getJobErrors(
                { params: { id: validId }, query: { page: "3", limit: "25" } },
                res
            );

            assert.strictEqual(res.statusCode, 200);
            assert.strictEqual(capture.skip, 50);
            assert.strictEqual(capture.limit, 25);
            assert.deepStrictEqual(res.body, {
                jobId: validId,
                errors: [],
                pagination: { page: 3, limit: 25, total: 0, totalPages: 0 }
            });
            console.log("[PASS] GET /jobs/:id/errors: explicit pagination and empty results");
        }

        // 8. Invalid ObjectId returns 400
        {
            const res = createMockRes();
            await jobController.getJobErrors({ params: { id: "not-an-objectid" }, query: {} }, res);
            assert.strictEqual(res.statusCode, 400);
            assert.deepStrictEqual(res.body, { message: "Invalid job id" });
            console.log("[PASS] GET /jobs/:id/errors: invalid ObjectId returns 400");
        }

        // 9. Valid but nonexistent Job returns 404
        {
            Job.exists = async () => null;
            const res = createMockRes();
            await jobController.getJobErrors({ params: { id: validId }, query: {} }, res);
            assert.strictEqual(res.statusCode, 404);
            assert.deepStrictEqual(res.body, { message: "Job not found" });
            console.log("[PASS] GET /jobs/:id/errors: nonexistent job returns 404");
        }

        // 10. Invalid page/limit return 400
        for (const query of [{ page: "0" }, { page: "-2" }, { page: "1.2" }, { limit: "0" }, { limit: "101" }, { limit: "xyz" }]) {
            const res = createMockRes();
            await jobController.getJobErrors({ params: { id: validId }, query }, res);
            assert.strictEqual(res.statusCode, 400);
        }
        console.log("[PASS] GET /jobs/:id/errors: invalid pagination returns 400");

        // 11. Database error returns 500 JSON
        {
            Job.exists = async () => {
                throw new Error("MongoDB connection lost");
            };
            const res = createMockRes();
            await jobController.getJobErrors({ params: { id: validId }, query: {} }, res);
            assert.strictEqual(res.statusCode, 500);
            assert.deepStrictEqual(res.body, { message: "Failed to fetch job errors" });
            console.log("[PASS] GET /jobs/:id/errors: database error returns 500 JSON");
        }
    } finally {
        Job.find = originalJobFind;
        Job.countDocuments = originalJobCount;
        Job.exists = originalJobExists;
        ImportError.find = originalErrorFind;
        ImportError.countDocuments = originalErrorCount;
    }
}

runTests().catch((err) => {
    console.error("Test failed:", err);
    process.exit(1);
});
