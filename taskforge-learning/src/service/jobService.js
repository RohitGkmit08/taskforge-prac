const Job = require("../models/Job.js");

async function createJob({type, payload}){
    const job = await Job.create({
        type,
        payload
    })

    return job;
}


module.exports = {createJob};