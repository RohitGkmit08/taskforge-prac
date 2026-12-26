const assert = require("assert");
const http = require("http");

// Stub csvImport.queue.js before loading app/routes so unit tests never open a Redis socket.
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

// Wrap getJobById before app.js mounts jobRoutes so we can exercise Express 5 async error forwarding
// without modifying production routes.
const jobController = require("../../src/controllers/jobController.js");
const originalGetJobById = jobController.getJobById;

jobController.getJobById = async (req, res, next) => {
    if (req.params && req.params.id === "async-boom") {
        throw new Error("Simulated unhandled async failure");
    }
    return originalGetJobById(req, res, next);
};

const app = require("../../src/app.js");

function startTestServer() {
    return new Promise((resolve, reject) => {
        const server = http.createServer(app);
        server.on("error", reject);
        server.listen(0, "127.0.0.1", () => {
            const addr = server.address();
            resolve({
                server,
                baseUrl: `http://127.0.0.1:${addr.port}`
            });
        });
    });
}

function closeTestServer(server) {
    return new Promise((resolve, reject) => {
        server.close((err) => {
            if (err) reject(err);
            else resolve();
        });
    });
}

async function runTests() {
    const originalConsoleError = console.error;
    const { server, baseUrl } = await startTestServer();

    try {
        // 1. Unknown route returns 404 JSON
        {
            const res = await fetch(`${baseUrl}/nonexistent-route`);
            const body = await res.json();
            assert.strictEqual(res.status, 404);
            assert.ok(res.headers.get("content-type").includes("application/json"));
            assert.deepStrictEqual(body, { message: "Route not found" });
            console.log("[PASS] 1. Unknown route returns 404 JSON");
        }

        // 2. Malformed JSON sent to POST /jobs returns 400 JSON
        {
            const res = await fetch(`${baseUrl}/jobs`, {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: "{invalid json"
            });
            const body = await res.json();
            assert.strictEqual(res.status, 400);
            assert.ok(res.headers.get("content-type").includes("application/json"));
            assert.deepStrictEqual(body, { message: "Invalid JSON payload" });
            console.log("[PASS] 2. Malformed JSON returns 400 JSON");
        }

        // 3. GET / continues returning 200 health-check response
        {
            const res = await fetch(`${baseUrl}/`);
            const text = await res.text();
            assert.strictEqual(res.status, 200);
            assert.strictEqual(text, "taskforge API is running");
            console.log("[PASS] 3. GET / returns 200 health check");
        }

        // 4. Unhandled async route error returns 500 JSON without leaking internal message
        {
            const loggedErrors = [];
            console.error = (...args) => {
                loggedErrors.push(args);
            };

            const res = await fetch(`${baseUrl}/jobs/async-boom`);
            const body = await res.json();

            console.error = originalConsoleError;

            assert.strictEqual(res.status, 500);
            assert.ok(res.headers.get("content-type").includes("application/json"));
            assert.deepStrictEqual(body, { message: "Internal server error" });
            assert.strictEqual(loggedErrors.length, 1);
            console.log("[PASS] 4. Unhandled async error returns 500 JSON");
        }
    } finally {
        jobController.getJobById = originalGetJobById;
        console.error = originalConsoleError;
        await closeTestServer(server);
    }
}

runTests().catch((err) => {
    console.error("Test failed:", err);
    process.exit(1);
});
