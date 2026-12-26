/**
- The Queue provides an interface for submitting jobs to Redis.
- we'll create a queue named: "csv-import-queue"
- Our producer will eventually submit jobs to this queue, and our worker will listen to the same queue.
 */
const {Queue} = require("bullmq");

// BullMQ needs Redis to store and coordinate its queue data.
const connection = require("../config/redis.js");

const csvImportQueue = new Queue("csv-import-queue", {
    connection
})

module.exports = csvImportQueue;
/**
csvImport.queue.js (creates BullMQ instance) --> redis.js (provides ioredis connection) --> Redis server (Stores and coordinates queue data)
 */