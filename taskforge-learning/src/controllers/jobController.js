const jobService = require("../services/jobService.js");
const { parsePaginationQuery } = require("../utils/pagination.js");

const SUPPORTED_JOB_TYPES = ["CSV_IMPORT"];
const VALID_JOB_STATUSES = ["QUEUED", "PROCESSING", "COMPLETED", "FAILED"];

async function createJob(req, res){
    /**
     *  req.body --> used for JSON payload
     *  req.params --> /jobs/:id (when data source is URL parameter)
     *  req.query --> /jobs?status=QUEUED ( when data is URL query string )
     */
    const {type, payload} = req.body || {};

    if (typeof type !== "string" || !type.trim()) {
        return res.status(400).json({
            message: "type must be a non-empty string"
        });
    }

    if (!SUPPORTED_JOB_TYPES.includes(type)) {
        return res.status(400).json({
            message: `Unsupported job type: ${type}`
        });
    }

    if (
        !payload ||
        /**This rejects strings, numbers, and arrays as payloads. */
        typeof payload !== "object" ||
        Array.isArray(payload)
    ) {
        return res.status(400).json({
            message: "payload must be a non-null object"
        });
    }

    if (
        typeof payload.filePath !== "string" ||
        !payload.filePath.trim()
    ) {
        return res.status(400).json({
            message: "payload.filePath must be a non-empty string"
        });
    }

    try {
        const job = await jobService.createJob({type, payload});
        return res.status(201).json({
            job,
            message: "a new job created"
        });
    } catch (err) {
        if (err.name === "ValidationError") {
            return res.status(400).json({
                message: err.message
            });
        }
        return res.status(500).json({
            message: "Failed to create job"
        });
    }
}
/**
1. Express received POST /jobs.
2. express.json() parsed the JSON body.
3. jobRoutes.js routed the request to jobController.createJob.
4. The controller validated type and payload.
5. The controller called jobService.createJob().
6. The service called Job.create().
7. Mongoose inserted the document into MongoDB.
8. MongoDB returned the created document.
9. Express sent the document back with HTTP 201.
 */


async function getJobById(req, res){
    const {id} = req.params;

    try {
        const job = await jobService.getJobById(id);
        if (!job) {
            return res.status(404).json({
                message: "Job not found"
            });
        }
        return res.status(200).json({ job });
    } catch (err) {
        if (err.name === "CastError") {
            return res.status(400).json({
                message: "Invalid job id"
            });
        }
        return res.status(500).json({
            message: "Failed to fetch job"
        });
    }
}

async function listJobs(req, res) {
    const query = req.query || {};
    const pagination = parsePaginationQuery(query, {
        defaultLimit: 20,
        maxLimit: 100
    });

    if (!pagination.valid) {
        return res.status(400).json({
            message: pagination.message
        });
    }

    const { status, type } = query;

    if (
        status !== undefined &&
        (typeof status !== "string" || !VALID_JOB_STATUSES.includes(status))
    ) {
        return res.status(400).json({
            message: `Invalid status filter: ${String(status)}`
        });
    }

    if (
        type !== undefined &&
        (typeof type !== "string" || !SUPPORTED_JOB_TYPES.includes(type))
    ) {
        return res.status(400).json({
            message: `Unsupported job type filter: ${String(type)}`
        });
    }

    try {
        const result = await jobService.listJobs({
            page: pagination.page,
            limit: pagination.limit,
            status,
            type
        });
        return res.status(200).json(result);
    } catch (err) {
        return res.status(500).json({
            message: "Failed to fetch jobs"
        });
    }
}

async function getJobErrors(req, res) {
    const { id } = req.params;

    if (!id || !/^[0-9a-fA-F]{24}$/.test(id)) {
        return res.status(400).json({
            message: "Invalid job id"
        });
    }

    const pagination = parsePaginationQuery(req.query || {}, {
        defaultLimit: 50,
        maxLimit: 100
    });

    if (!pagination.valid) {
        return res.status(400).json({
            message: pagination.message
        });
    }

    try {
        const result = await jobService.getJobErrors(id, {
            page: pagination.page,
            limit: pagination.limit
        });

        if (!result) {
            return res.status(404).json({
                message: "Job not found"
            });
        }

        return res.status(200).json(result);
    } catch (err) {
        if (err.name === "CastError") {
            return res.status(400).json({
                message: "Invalid job id"
            });
        }
        return res.status(500).json({
            message: "Failed to fetch job errors"
        });
    }
}

async function retryJob(req, res) {
    const { id } = req.params;

    if (!id || !/^[0-9a-fA-F]{24}$/.test(id)) {
        return res.status(400).json({
            message: "Invalid job id"
        });
    }

    try {
        const job = await jobService.retryJob(id);
        return res.status(200).json({
            job,
            message: "Job scheduled for retry"
        });
    } catch (err) {
        if (err.status === 404 || err.status === 409) {
            return res.status(err.status).json({
                message: err.message
            });
        }
        if (err.name === "CastError") {
            return res.status(400).json({
                message: "Invalid job id"
            });
        }
        return res.status(500).json({
            message: "Failed to retry job"
        });
    }
}

module.exports = {createJob, getJobById, listJobs, getJobErrors, retryJob};