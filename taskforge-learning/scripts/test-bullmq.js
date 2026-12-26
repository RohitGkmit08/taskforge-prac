require("dotenv").config();

const csvImportQueue = require("../src/queues/csvImport.queue.js")

async function testQueue() {
    try {
        const job = await csvImportQueue.add("test-job", {
            message: "Hello BullMQ"
        });

        console.log("BullMQ job added:", job.id);
        console.log("Job data:", job.data);


    } catch (error) {
        console.error("Queue error:", error);
    } finally {
        await csvImportQueue.close();
    }
}

testQueue();