/**
We need Redis for two purposes:
- Direct Redis operations through ioredis.
- BullMQ queue and worker communication.
 */
const IORedis = require("ioredis");

const connection = new IORedis({
    host: process.env.REDIS_HOST,
    port: Number(process.env.REDIS_PORT),
    maxRetriesPerRequest: null
});

module.exports = connection;