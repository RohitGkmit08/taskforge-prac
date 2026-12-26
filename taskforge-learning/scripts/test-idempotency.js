require("dotenv").config();

const mongoose = require("mongoose");
const ImportedRecord = require("../src/models/ImportedRecord");

async function testIdempotency() {
    try {
        await mongoose.connect(process.env.MONGO_URI);

        /**
        ImportedRecord.init() waits for Mongoose's model initialization, including index creation when automatic index creation is enabled.
        We use it here to make sure the index is ready before testing.
         */
        await ImportedRecord.init();

        const jobId = new mongoose.Types.ObjectId(); // This generates a new MongoDB ObjectId.

        const record = {
            jobId,
            id: "100",
            name: "Alice",
            email: "alice@example.com",
            age: 25
        };

        // First insertion
        await ImportedRecord.create(record);
        console.log("First insertion successful");

        // Attempt to insert the same record again
        await ImportedRecord.create(record);
        console.log("Second insertion successful");

    } catch (error) {
        if (error.code === 11000) {
            console.log("Duplicate record rejected by MongoDB");
        } else {
            console.error(error);
        }
    } finally {
        await mongoose.disconnect();
    }
}

testIdempotency();