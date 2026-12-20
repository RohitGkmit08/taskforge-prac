/**
 * Worker responsibilities:
 * 1. Listen to csv-import-queue.
 * 2. Receive a job from BullMQ (stored in Redis).
 * 3. Read the MongoDB Job document using the job ID.
 * 4. Update its status from QUEUED to PROCESSING.
 * 5. Read and parse the CSV file.
 * 6. Update the Database Job with the processing result.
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
const { validateAndTransformRecord } = require("../validator/csvValidator.js");

const { createBatches } = require("../utils/createBatches.js");

const ImportedRecord = require("../models/ImportedRecord.js");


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

        const jobId = queueJob.data.jobId;

        if (!jobId || !/^[0-9a-fA-F]{24}$/.test(jobId)) {
            throw new Error(`Invalid or missing MongoDB jobId: ${jobId}`);
        }

        const dbJob = await Job.findById(jobId);

        if (!dbJob) {
            throw new Error(`Job not found in MongoDB for jobId: ${jobId}`);
        }

        dbJob.status = "PROCESSING";
        dbJob.attempts += 1;
        await dbJob.save();

        const requestedFilePath = dbJob.payload && dbJob.payload.filePath;

        if (!requestedFilePath || typeof requestedFilePath !== "string") {
            const err = new Error("Missing or invalid payload.filePath");

            dbJob.status = "FAILED";
            dbJob.error = err.message;
            await dbJob.save();

            throw err;
            /**
             * This error is important. It tells JavaScript that the current operation has failed.
             * The error propagates out of the Worker processor, allowing BullMQ to recognise that the Queue Job failed.
             * If retries are configured, BullMQ may attempt the job again.
             */
        }

        const projectRoot = path.resolve(__dirname, "../..");
        const filePath = path.resolve(projectRoot, requestedFilePath);

        if (filePath !== projectRoot && !filePath.startsWith(projectRoot + path.sep)) {
            const err = new Error(
                `Invalid filePath outside project directory: ${requestedFilePath}`
            );

            dbJob.status = "FAILED";
            dbJob.error = err.message;
            await dbJob.save();

            throw err;
        }

        try {
            // Declare arrays to store valid and invalid records.
            const validRecords = [];
            const invalidRecords = [];

            // Read the CSV file and parse its contents.
            await new Promise((resolve, reject) => {
                fs.createReadStream(filePath)
                    .on("error", reject)
                    .pipe(csv())
                    .on("data", (row) => {
                        const result = validateAndTransformRecord(row);

                        if (result.valid) {
                            validRecords.push(result.data);
                            console.log("valid records:", result.data);
                        } else {
                            invalidRecords.push({
                                row,
                                error: result.error
                            });

                            console.log("invalid records:", result.error);
                        }
                    })
                    .on("end", () => {
                        console.log("CSV parsing completed");
                        resolve();
                    })
                    .on("error", reject);
            });

            // Read the saved checkpoint after CSV parsing is complete.
            const startIndex = dbJob.checkpoint || 0;

            // Make sure the saved checkpoint is within the valid record count.
            if (startIndex > validRecords.length) {
                throw new Error(
                    `Checkpoint ${startIndex} exceeds valid record count ${validRecords.length}`
                );
            }

            // Create a new array containing only records after the checkpoint.
            const remainingRecords = [];

            for (let i = startIndex; i < validRecords.length; i++) {
                remainingRecords.push(validRecords[i]);
            }

            console.log("Saved checkpoint:", startIndex);
            console.log("Records remaining:", remainingRecords.length);

            // Create batches from the remaining valid records.
            const batchSize = 1;
            const batches = createBatches(remainingRecords, batchSize);

            console.log("Total batches:", batches.length);
            console.log("Batches:", batches);

            let completedRecords = startIndex;
            const totalRecords = validRecords.length;
            const checkpointInterval = 2500;

            // Calculate the next checkpoint milestone.
            let nextCheckpoint =
                (Math.floor(startIndex / checkpointInterval) + 1) *
                checkpointInterval;

            for (const batch of batches) {
                const recordsToInsert = batch.map((record) => ({
                    ...record,
                    jobId: dbJob._id
                }));

                await ImportedRecord.insertMany(recordsToInsert);

                // We use await so the Worker waits for the insertion to finish before moving to the next batch.

                completedRecords += batch.length;

                // Update progress using the total records completed across all attempts.
                dbJob.progress = Math.round(
                    (completedRecords / totalRecords) * 100
                );

                /**
                 * When completedRecords reaches the next checkpoint milestone,
                 * or when all records have been inserted, update the checkpoint.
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

                await dbJob.save();

                console.log(
                    `Inserted records: ${completedRecords}/${totalRecords}. ` +
                    `Checkpoint: ${dbJob.checkpoint}. ` +
                    `Progress: ${dbJob.progress}%`
                );
            }

            // Update the Database Job after successful CSV parsing.
            dbJob.status = "COMPLETED";
            dbJob.progress = 100;
            dbJob.checkpoint = totalRecords;
            dbJob.result = {
                totalRecords: validRecords.length + invalidRecords.length,
                validRecords: validRecords.length,
                invalidRecords: invalidRecords.length,
                records: validRecords,
                errors: invalidRecords
            };
            dbJob.error = null;

            await dbJob.save();

            console.log("Database job:", dbJob);

            return dbJob.result;

        } catch (error) {
            // Update the Database Job if CSV processing fails.
            dbJob.status = "FAILED";
            dbJob.error = error.message;

            await dbJob.save();

            throw error;
        }
    },
    {
        connection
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
