
const mongoose = require("mongoose");

const importErrorSchema = new mongoose.Schema(
    {
        jobId: {
            type: mongoose.Schema.Types.ObjectId,
            ref: "Job",
            required: true
        },

        rowNumber: {
            type: Number,
            required: true,
            min: 1
        },

        originalData: {
            type: mongoose.Schema.Types.Mixed,
            required: true
        },

        error: {
            type: String,
            required: true
        }
    },
    {
        timestamps: true
    }
);

// Prevent duplicate error records for the same row in the same job.
importErrorSchema.index(
    { jobId: 1, rowNumber: 1 },
    { unique: true }
);

module.exports = mongoose.model("ImportError", importErrorSchema);