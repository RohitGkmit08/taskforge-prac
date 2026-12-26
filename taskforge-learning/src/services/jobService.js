const Job = require("../models/Job.js");
const ImportError = require("../models/ImportError.js");
const csvImportQueue = require("../queues/csvImport.queue.js");

async function createJob({type, payload}){
    const job = await Job.create({
        type,
        payload
    })
    
    // Submit the MongoDb_Id to BullMq
    try {
        await csvImportQueue.add("csv-import", {
            jobId: job._id.toString()
        },{
             attempts: 3, //BullMQ allows up to 3 processing attempts in total.
             backoff: {
                type: "fixed", // Uses a fixed retry delay.
                 delay: 2000   // Waits 2 seconds before retrying.
             }
        });
    } catch (queueError) {
        try {
            job.status = "FAILED";
            job.error = `Queue submission failed: ${queueError.message}`;
            await job.save();
        } catch (saveError) {
            console.error(
                `Failed to mark job ${job._id} as FAILED after queue submission error:`,
                saveError
            );
        }

        throw queueError;
    }

    return job;
}


async function getJobById(jobId){
    return Job.findById(jobId);
}

async function listJobs({ page, limit, status, type }) {
    const filter = {};

    if (status) {
        filter.status = status;
    }

    if (type) {
        filter.type = type;
    }

    const skip = (page - 1) * limit;

    const [jobs, total] = await Promise.all([
        Job.find(filter)
            .select("-payload -__v")
            .sort({ createdAt: -1, _id: -1 })
            .skip(skip)
            .limit(limit)
            .lean(),
        Job.countDocuments(filter)
    ]);

    const totalPages = total === 0 ? 0 : Math.ceil(total / limit);

    return {
        jobs,
        pagination: {
            page,
            limit,
            total,
            totalPages
        }
    };
}

async function getJobErrors(jobId, { page, limit }) {
    const parentExists = await Job.exists({ _id: jobId });

    if (!parentExists) {
        return null;
    }

    const filter = { jobId };
    const skip = (page - 1) * limit;

    const [errors, total] = await Promise.all([
        ImportError.find(filter)
            .select("-__v")
            .sort({ rowNumber: 1 })
            .skip(skip)
            .limit(limit)
            .lean(),
        ImportError.countDocuments(filter)
    ]);

    const totalPages = total === 0 ? 0 : Math.ceil(total / limit);

    return {
        jobId: String(jobId),
        errors,
        pagination: {
            page,
            limit,
            total,
            totalPages
        }
    };
}

module.exports = {createJob, getJobById, listJobs, getJobErrors};