const Job = require("../models/job.js");

async function createJob({type, payload}){
    const job = await Job.create({
        type,
        payload
    })

    return job;
}


module.exports = {createJob};