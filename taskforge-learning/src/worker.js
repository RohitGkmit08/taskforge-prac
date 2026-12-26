const path = require("path");
require("dotenv").config({
    path: path.resolve(__dirname, "../.env")
});

const connectDB = require("./config/db.js");

async function startWorker() {
    await connectDB();

    const worker = require("./workers/csvImport.worker.js");
    await worker.waitUntilReady();

    console.log("taskforge worker has started");
}

startWorker().catch((err) => {
    console.error("Worker setup failed:", err);
    process.exit(1);
});

/**
1. Producer - csvImportQueue.add() submitted a job.

2. Redis - Stored the job in csv-import-queue.

3. Worker - Picked up job 11.

4. Processor function - Executed your callback and printed Received job: 11.

 */