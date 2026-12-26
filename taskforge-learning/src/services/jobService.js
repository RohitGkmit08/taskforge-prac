const Job = require("../models/Job.js");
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

module.exports = {createJob, getJobById};