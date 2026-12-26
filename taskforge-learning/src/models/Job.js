/** SCHEMA - The schema defines which fields are allowed, their data types, default values and validation rules.

MODEL - The model allows us to perform operations such as:

Job.create({...});
Job.findById(id);
Job.findByIdAndUpdate(id, {...});
 */


const mongoose = require("mongoose");

const jobSchema = new mongoose.Schema({
    type: {
        type: String,
        required: true,
        enum: ["CSV_IMPORT"]
    },

    status: {
        type: String,
        required: true,
        enum: ["QUEUED", "PROCESSING", "COMPLETED", "FAILED"],
        default: "QUEUED"
    },

    payload: {
        type: mongoose.Schema.Types.Mixed,
        required: true
    },

    progress: {
        type: Number,
        default: 0,
        min: 0,
        max: 100
    },

    attempts: {
        type: Number,
        default: 0,
        min: 0
    },

    result: {
        type: mongoose.Schema.Types.Mixed,
        default: null
    },

    error: {
        type: String,
        default: null
    },

    checkpoint: {
        type: Number,
        default: 0,
        min: 0
    },

    manualRetryCount: {
        type: Number,
        default: 0,
        min: 0
    },

    retryInProgress: {
        type: Boolean,
        default: false
    },

    pendingRetryToken: {
        type: String,
        default: null
    }
}, {
    timestamps: true
});

jobSchema.index({ createdAt: -1, _id: -1 });
jobSchema.index({ status: 1, createdAt: -1, _id: -1 });

const Job = mongoose.model("Job", jobSchema);

module.exports = Job;

/**
 * SAVING EXISING JOB DOCUMENT TO MONGODB - using .create()
 
const newJob = await Job.create({
    type: "CSV_IMPORT",
    payload: {
        filePath: "/uploads/users.csv"
    }
});

- MongoDB will persist the job and generate its _id.
- We will then use that ID to associate the MongoDB job with the BullMQ job.
- This is how the worker will eventually know which MongoDB document it needs to retrieve.
 */