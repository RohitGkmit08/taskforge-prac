/**
Its initial responsibility will be deliberately small:
1. Listen to csv-import-queue.
2. Receive a job from Redis.
3. Read the MongoDB Job document using the job ID.
4. Update its status from QUEUED to PROCESSING.

A BullMQ Worker:
- Connects to a named queue.
- Waits for jobs to become available.
- Picks up a job.
- Executes a processor function.
- Marks the job as completed or failed based on the processor's result.
 */

const { Worker } = require("bullmq");
const mongoose = require("mongoose");

const connection = require("../config/redis.js");
const Job = require("../models/Job.js");

const worker = new Worker(
    "csv-import-queue",

    /** This is the processor function. 
    - Whenever BullMQ assigns a job to this Worker, 
    it executes this function and passes the BullMQ job object as queueJob.

    - queueJob —> the job stored and managed by BullMQ in Redis.
    - job -> the Mongoose model representing our application's job document.
     */
    async (queueJob) => {
        console.log("Received job:", queueJob.id);
        console.log("Job data:", queueJob.data);

        const jobId = queueJob.data.jobId;
        if (!jobId) {
            throw new Error(`Invalid or missing MongoDB jobId: ${jobId}`);
        }

        const dbJob = await Job.findById(jobId);
        if (!dbJob) {
            throw new Error(`Job not found in MongoDB for jobId: ${jobId}`);
        }

        dbJob.status = "PROCESSING";
        await dbJob.save();

        console.log("Database job:", dbJob);
        return dbJob;
    },
    {
        connection
    }
);

worker.on("completed", (job) => {
    console.log("Job completed:", job.id);
});

worker.on("failed", (job, err) => {
    console.error(`Job failed (${job?.id}):`, err.message);
});

module.exports = worker;