const fs = require("fs");
const csv = require("csv-parser");
const path = require("path");

const Job = require("../models/Job.js");
const { validateAndTransformRecord } = require("../validators/csvValidator.js");
const { createBatches } = require("../utils/createBatches.js");
const ImportedRecord = require("../models/ImportedRecord.js");
const ImportError = require("../models/ImportError.js");

/**
 * Process a CSV import job: read and validate CSV rows, persist invalid rows
 * in ImportError, persist valid records in batches with upsert idempotency,
 * update progress and checkpoints, and finalize the MongoDB Job document.
 *
 * @param {object} params
 * @param {string} params.jobId MongoDB Job document ID
 * @param {number} [params.maxAttempts=1] Maximum BullMQ attempts configured for the job
 * @returns {Promise<object>} Job result summary
 */
async function processCsvImportJob({ jobId, maxAttempts = 1 }) {
    // Keep the Database Job reference accessible to the catch block.
    // It remains null if validation or MongoDB lookup fails.
    let dbJob = null;

    try {
        if (!jobId || !/^[0-9a-fA-F]{24}$/.test(jobId)) {
            throw new Error(`Invalid or missing MongoDB jobId: ${jobId}`);
        }

        // Mark the Database Job as PROCESSING and atomically consume any pending manual-retry token
        // so manualRetryCount is incremented at most once even if the worker starts before the API finishes.
        dbJob = await Job.findOneAndUpdate(
            { _id: jobId, pendingRetryToken: { $ne: null } },
            {
                $set: {
                    status: "PROCESSING",
                    pendingRetryToken: null,
                    retryInProgress: false
                },
                $inc: {
                    attempts: 1,
                    manualRetryCount: 1
                }
            },
            { returnDocument: "after" }
        );

        if (!dbJob) {
            dbJob = await Job.findById(jobId);

            if (!dbJob) {
                throw new Error(`Job not found in MongoDB for jobId: ${jobId}`);
            }

            // Mark the Database Job as PROCESSING.
            dbJob.status = "PROCESSING";
            dbJob.attempts += 1;

            await dbJob.save();
        }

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
            dbJob.status =
                dbJob.attempts >= maxAttempts ? "FAILED" : "QUEUED";

            dbJob.error = error.message;

            await dbJob.save();
        }

        // Rethrow so BullMQ can manage retries.
        throw error;
    }
}

module.exports = {
    processCsvImportJob
};
