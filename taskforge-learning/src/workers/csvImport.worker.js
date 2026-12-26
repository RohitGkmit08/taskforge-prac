/**
 * Worker responsibilities:
 * 1. Listen to csv-import-queue.
 * 2. Receive a job from BullMQ (stored in Redis).
 * 3. Read the MongoDB Job document using the job ID.
 * 4. Update its status from QUEUED to PROCESSING.
 * 5. Read and parse the CSV file.
 * 6. Validate and transform CSV records.
 * 7. Persist records in batches.
 * 8. Update progress and checkpoints.
 * 9. Update the Database Job with the processing result.
 *
 * A BullMQ Worker:
 * - Connects to a named queue.
 * - Waits for jobs to become available.
 * - Picks up a job.
 * - Executes a processor function.
 * - Marks the Queue Job as completed or failed based on the processor's result.
 */

const fs = require("fs");
const csv = require("csv-parser");
const path = require("path");

const { Worker } = require("bullmq");

const connection = require("../config/redis.js");
const Job = require("../models/Job.js");
const { validateAndTransformRecord } = require("../validators/csvValidator.js");
const { createBatches } = require("../utils/createBatches.js");
const ImportedRecord = require("../models/ImportedRecord.js");
const ImportError = require("../models/ImportError.js");

const worker = new Worker(
    "csv-import-queue",

    /**
     * This is the processor function.
     *
     * - Whenever BullMQ assigns a job to this Worker,
     *   it executes this function and passes the BullMQ job object as queueJob.
     *
     * - queueJob -> the job stored and managed by BullMQ in Redis.
     * - dbJob -> the MongoDB document representing our application's job.
     */
    async (queueJob) => {
        console.log("Received job:", queueJob.id);
        console.log("Job data:", queueJob.data);

        // Keep the Database Job reference accessible to the catch block.
        // It remains null if validation or MongoDB lookup fails.
        let dbJob = null;

        try {
            // Extract and validate the MongoDB Database Job ID.
            const jobId = queueJob.data.jobId;

            if (!jobId || !/^[0-9a-fA-F]{24}$/.test(jobId)) {
                throw new Error(`Invalid or missing MongoDB jobId: ${jobId}`);
            }

            // Fetch the Database Job from MongoDB.
            dbJob = await Job.findById(jobId);

            if (!dbJob) {
                throw new Error(`Job not found in MongoDB for jobId: ${jobId}`);
            }

            // Mark the Database Job as PROCESSING.
            dbJob.status = "PROCESSING";
            dbJob.attempts += 1;

            await dbJob.save();

            // Validate the requested CSV file path.
            const requestedFilePath =
                dbJob.payload && dbJob.payload.filePath;

            if (!requestedFilePath || typeof requestedFilePath !== "string") {
                throw new Error("Missing or invalid payload.filePath");
            }

            const projectRoot = path.resolve(__dirname, "../..");
            const filePath = path.resolve(projectRoot, requestedFilePath);

            // Prevent access to paths outside the project directory.
            if (
                filePath !== projectRoot &&
                !filePath.startsWith(projectRoot + path.sep)
            ) {
                throw new Error(
                    `Invalid filePath outside project directory: ${requestedFilePath}`
                );
            }

            // Store valid and invalid CSV records separately.
            const validRecords = [];
            const invalidRecords = [];

            let rowNumber = 1; // CSV header is record 1

            // Read the CSV file and validate each record.
            await new Promise((resolve, reject) => {
                fs.createReadStream(filePath)
                    .on("error", reject)
                    .pipe(csv())
                    .on("data", (row) => {
                        rowNumber++;

                        const result = validateAndTransformRecord(row);

                        if (result.valid) {
                            validRecords.push(result.data);
                        } else {
                            invalidRecords.push({
                                rowNumber,
                                originalData: row,
                                error: result.error
                            });
                        }
                    })
                    .on("end", () => {
                        console.log("CSV parsing completed");
                        resolve();
                    })
                    .on("error", reject);
            });

            // Persist invalid CSV records in MongoDB.
            if (invalidRecords.length > 0) {
                await ImportError.bulkWrite(
                    invalidRecords.map((record) => ({
                        updateOne: {
                            filter: {
                                jobId: dbJob._id,
                                rowNumber: record.rowNumber
                            },
                            update: {
                                $set: {
                                    jobId: dbJob._id,
                                    rowNumber: record.rowNumber,
                                    originalData: record.originalData,
                                    error: record.error
                                }
                            },
                            upsert: true
                        }
                    }))
                );
            }

            console.log(
                `Persisted ${invalidRecords.length} invalid CSV records`
            );

            // Read the last successfully saved checkpoint.
            const startIndex = dbJob.checkpoint || 0;

            if (startIndex > validRecords.length) {
                throw new Error(
                    `Checkpoint ${startIndex} exceeds valid record count ${validRecords.length}`
                );
            }

            // Only process records after the saved checkpoint.
            const remainingRecords = [];

            for (let i = startIndex; i < validRecords.length; i++) {
                remainingRecords.push(validRecords[i]);
            }

            console.log("Saved checkpoint:", startIndex);
            console.log("Records remaining:", remainingRecords.length);

            // Divide remaining records into batches.
            const batchSize = 500;
            const batches = createBatches(remainingRecords, batchSize);

            console.log("Total batches:", batches.length);

            let completedRecords = startIndex;

            const totalRecords = validRecords.length;
            const checkpointInterval = 2500;

            // Calculate the next checkpoint milestone.
            let nextCheckpoint =
                (Math.floor(startIndex / checkpointInterval) + 1) *
                checkpointInterval;

            for (const batch of batches) {
                // Add the Database Job ID to every imported record.
                const recordsToInsert = batch.map((record) => ({
                    ...record,
                    jobId: dbJob._id
                }));

                /**
                 * Use bulkWrite with upsert.
                 *
                 * If a record with the same jobId and id exists,
                 * update it instead of inserting a duplicate.
                 *
                 * If it doesn't exist, insert it.
                 *
                 * This makes retrying an already-persisted batch safe.
                 */
                await ImportedRecord.bulkWrite(
                    recordsToInsert.map((record) => ({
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

                // Update the number of processed records.
                completedRecords += batch.length;

                // Update overall progress.
                dbJob.progress = totalRecords === 0
                    ? 100
                    : Math.round(
                        (completedRecords / totalRecords) * 100
                    );

                /**
                 * Save a checkpoint when the next milestone
                 * is reached, or when all records are processed.
                 */
                if (
                    completedRecords >= nextCheckpoint ||
                    completedRecords === totalRecords
                ) {
                    dbJob.checkpoint = completedRecords;

                    // Move to the next checkpoint milestone.
                    while (nextCheckpoint <= completedRecords) {
                        nextCheckpoint += checkpointInterval;
                    }
                }

                // Persist progress and checkpoint in MongoDB.
                await dbJob.save();

                console.log(
                    `Inserted records: ${completedRecords}/${totalRecords}. ` +
                    `Checkpoint: ${dbJob.checkpoint}. ` +
                    `Progress: ${dbJob.progress}%`
                );
            }

            // Mark the Database Job as completed.
            dbJob.status = "COMPLETED";
            dbJob.progress = 100;
            dbJob.checkpoint = totalRecords;

            dbJob.result = {
                totalRecords: validRecords.length + invalidRecords.length,
                validRecords: validRecords.length,
                invalidRecords: invalidRecords.length
            };

            dbJob.error = null;

            await dbJob.save();

            console.log("Database job:", dbJob);

            return dbJob.result;

        } catch (error) {
            /**
             * Mark the Database Job as FAILED only when all
             * configured BullMQ attempts have been exhausted.
             *
             * Otherwise, mark it QUEUED for another attempt.
             */

            // A Database Job may not exist if ID validation or lookup failed.
            if (dbJob) {
                const maxAttempts =
                    (queueJob.opts && queueJob.opts.attempts) || 1;

                dbJob.status =
                    dbJob.attempts >= maxAttempts ? "FAILED" : "QUEUED";

                dbJob.error = error.message;

                await dbJob.save();
            }

            // Rethrow so BullMQ can manage retries.
            throw error;
        }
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

module.exports = worker;
