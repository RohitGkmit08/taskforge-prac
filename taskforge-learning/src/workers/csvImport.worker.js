/**
 * Worker responsibilities:
 * 1. Listen to csv-import-queue.
 * 2. Receive a job from BullMQ (stored in Redis).
 * 3. Delegate CSV processing to csvImportService.
 * 4. Report completion, failure, and worker error events.
 */

const { Worker } = require("bullmq");

const connection = require("../config/redis.js");
const { processCsvImportJob } = require("../services/csvImportService.js");

/**
 * Create and configure the BullMQ CSV import Worker.
 * Importing this module does not start a worker; callers must invoke this factory.
 *
 * @returns {Worker} Configured BullMQ Worker instance
 */
function createCsvImportWorker() {
    const worker = new Worker(
        "csv-import-queue",
        async (queueJob) => {
            console.log("Received job:", queueJob.id);
            console.log("Job data:", queueJob.data);

            const maxAttempts =
                (queueJob.opts && queueJob.opts.attempts) || 1;

            return processCsvImportJob({
                jobId: queueJob.data && queueJob.data.jobId,
                maxAttempts
            });
        },
        {
            connection,
            concurrency: 2
        }
    );

    // Fired when a BullMQ Queue Job completes successfully.
    worker.on("completed", (queueJob, result) => {
        console.log(
            `Job ${queueJob.id} completed. ` +
            `Valid: ${result.validRecords}, ` +
            `Invalid: ${result.invalidRecords}`
        );
    });

    // Fired when a BullMQ Queue Job fails.
    worker.on("failed", (queueJob, err) => {
        console.error(
            `Job ${queueJob ? queueJob.id : "unknown"} failed:`,
            err.message
        );
    });

    // Fired when the Worker encounters an error.
    worker.on("error", (err) => {
        console.error("Worker error:", err);
    });

    return worker;
}

module.exports = {
    createCsvImportWorker
};
