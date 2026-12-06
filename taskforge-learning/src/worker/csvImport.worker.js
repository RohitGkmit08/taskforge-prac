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

const connection = require("../config/redis.js");
const Job = require("../models/job.js");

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
    },
    {
        connection
    }
);
worker.on("completed", (job) => {
    console.log("Job completed:", job.id);
});
module.exports = worker;