
require("dotenv").config({
    path: require("path").resolve(__dirname, "../.env")
});

const connectDB = require("../src/config/db.js")
//const Job = require("../src/models/Job.js")

async function testJobModel() {
    try {
        
        await connectDB();

       
        const job = await Job.create({
            type: "CSV_IMPORT",
            payload: {
                filePath: "/uploads/users.csv"
            }
        });

       
        console.log("Job created successfully:");
        console.log(job);

    } catch (err) {
        console.error("Job creation failed:", err.message);
    } finally {
        
        const mongoose = require("mongoose");
        await mongoose.connection.close();
        console.log("MongoDB connection closed");
    }
}

testJobModel();
