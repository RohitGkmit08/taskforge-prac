require("dotenv").config();

const connection = require("../src/config/redis.js")

async function testConnection() {
    try {
        const result = await connection.ping();
        console.log("Redis connection:", result);
    } catch (error) {
        console.error("Redis connection failed:", error);
    } finally {
        await connection.quit();
    }
}

testConnection();