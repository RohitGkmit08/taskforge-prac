const Job = require("../models/Job.js");
const csvImportQueue = require("../queue/csvImport.queue.js");

async function createJob({type, payload}){
    const job = await Job.create({
        type,
        payload
    })
    
    // Submit the MongoDb_Id to BullMq
    await csvImportQueue.add("csv-import", {
        jobId: job._id.toString()
    })
    return job;
}


async function getJobById(jobId){
    return Job.findById(jobId);
}

module.exports = {createJob, getJobById};