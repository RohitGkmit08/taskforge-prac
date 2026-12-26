const crypto = require("crypto");
const Job = require("../models/Job.js");
const ImportError = require("../models/ImportError.js");
const csvImportQueue = require("../queues/csvImport.queue.js");

const MAX_MANUAL_RETRIES = 3;

function createHttpError(status, message) {
    const err = new Error(message);
    err.status = status;
    return err;
}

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
             jobId: job._id.toString(),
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

async function restorePreRetryState(jobId, retryToken, { attempts, error }) {
    try {
        const res = await Job.updateOne(
            { _id: jobId, pendingRetryToken: retryToken, status: "FAILED" },
            {
                $set: {
                    attempts,
                    error,
                    retryInProgress: false,
                    pendingRetryToken: null
                }
            }
        );

        return {
            restored: res.matchedCount === 1,
            matchedCount: res.matchedCount
        };
    } catch (restoreError) {
        console.error(
            `Failed to restore pre-retry state and release lock for job ${jobId}:`,
            restoreError
        );
        throw restoreError;
    }
}

async function clearConsumedRetryLock(jobId, observedJob) {
    const clearedJob = await Job.findOneAndUpdate(
        {
            _id: jobId,
            pendingRetryToken: null,
            retryInProgress: true,
            manualRetryCount: observedJob.manualRetryCount
        },
        { $set: { retryInProgress: false } },
        { returnDocument: "after" }
    );

    if (clearedJob) {
        return clearedJob;
    }

    const currentJob = await Job.findById(jobId);
    if (!currentJob) {
        const missingError = new Error(
            `Job document ${jobId} no longer exists during retry lock cleanup`
        );
        console.error(
            `CRITICAL: Job document ${jobId} missing during retry lock cleanup`
        );
        throw missingError;
    }

    return currentJob;
}

async function finalizeScheduledRetry(jobId, retryToken) {
    // 1. If the worker has not picked it up yet, transition FAILED -> QUEUED and consume token.
    let updatedJob = await Job.findOneAndUpdate(
        { _id: jobId, pendingRetryToken: retryToken, status: "FAILED" },
        {
            $set: {
                status: "QUEUED",
                retryInProgress: false,
                pendingRetryToken: null
            },
            $inc: { manualRetryCount: 1 }
        },
        { returnDocument: "after" }
    );

    // 2. If the worker already changed status (e.g. PROCESSING/COMPLETED) but hasn't consumed token yet.
    if (!updatedJob) {
        updatedJob = await Job.findOneAndUpdate(
            { _id: jobId, pendingRetryToken: retryToken },
            {
                $set: {
                    retryInProgress: false,
                    pendingRetryToken: null
                },
                $inc: { manualRetryCount: 1 }
            },
            { returnDocument: "after" }
        );
    }

    // 3. If the worker already consumed pendingRetryToken and incremented manualRetryCount.
    if (!updatedJob) {
        const existingJob = await Job.findById(jobId);

        if (!existingJob) {
            const missingError = new Error(
                `Job document ${jobId} no longer exists after BullMQ retry`
            );
            console.error(
                `CRITICAL: BullMQ retry succeeded for job ${jobId} but MongoDB document is missing`
            );
            throw missingError;
        }

        if (existingJob.retryInProgress) {
            updatedJob = await clearConsumedRetryLock(jobId, existingJob);
        } else {
            updatedJob = existingJob;
        }
    }

    return updatedJob;
}

async function reconcilePendingRetry(jobId, retryToken, previousState) {
    const bullJob = await csvImportQueue.getJob(jobId);

    if (!bullJob) {
        throw new Error(
            `Cannot reconcile job ${jobId}: BullMQ job not found after ambiguous retry`
        );
    }

    const bullState = await bullJob.getState();

    if (bullState === "failed") {
        // BullMQ 'failed' does not prove the retry never ran: the worker may have consumed the token
        // and exhausted all attempts again before reconciliation ran. Inspect MongoDB first.
        const currentJob = await Job.findById(jobId);

        if (!currentJob) {
            throw new Error(
                `Cannot reconcile job ${jobId}: MongoDB document missing`
            );
        }

        if (currentJob.pendingRetryToken === null) {
            // Worker already consumed the pendingRetryToken and incremented manualRetryCount.
            const finalJob = currentJob.retryInProgress
                ? await clearConsumedRetryLock(jobId, currentJob)
                : currentJob;
            return { scheduled: true, job: finalJob };
        }

        if (currentJob.pendingRetryToken !== retryToken) {
            throw new Error(
                `Cannot reconcile job ${jobId}: pendingRetryToken mismatch`
            );
        }

        if (currentJob.status !== "FAILED") {
            const updatedJob = await finalizeScheduledRetry(jobId, retryToken);
            return { scheduled: true, job: updatedJob };
        }

        // Token is still present and status is still FAILED: attempt conditional restoration.
        const restoreResult = await restorePreRetryState(jobId, retryToken, previousState);

        if (restoreResult.restored) {
            return { scheduled: false, job: null };
        }

        // Conditional restore matched 0 docs; check whether worker consumed token concurrently.
        const afterRestoreJob = await Job.findById(jobId);
        if (afterRestoreJob && afterRestoreJob.pendingRetryToken === null) {
            const finalJob = afterRestoreJob.retryInProgress
                ? await clearConsumedRetryLock(jobId, afterRestoreJob)
                : afterRestoreJob;
            return { scheduled: true, job: finalJob };
        }

        throw new Error(
            `Cannot reconcile job ${jobId}: conditional restoration matched 0 documents`
        );
    }

    if (
        bullState === "waiting" ||
        bullState === "active" ||
        bullState === "delayed" ||
        bullState === "completed" ||
        bullState === "prioritized"
    ) {
        // Confirmed Redis did schedule the retry despite the lost acknowledgement.
        const updatedJob = await finalizeScheduledRetry(jobId, retryToken);
        return { scheduled: true, job: updatedJob };
    }

    throw new Error(
        `Cannot reconcile job ${jobId}: unexpected BullMQ state '${bullState}'`
    );
}

async function retryJob(jobId) {
    const retryToken = crypto.randomUUID();

    // Atomically acquire retry lock, set pendingRetryToken, and reset attempts/error
    // BEFORE BullMQ scheduling so an immediate worker pickup never sees stale attempts.
    const lockedJob = await Job.findOneAndUpdate(
        {
            _id: jobId,
            status: "FAILED",
            manualRetryCount: { $lt: MAX_MANUAL_RETRIES },
            retryInProgress: { $ne: true },
            pendingRetryToken: null
        },
        {
            $set: {
                retryInProgress: true,
                pendingRetryToken: retryToken,
                attempts: 0,
                error: null
            }
        },
        { returnDocument: "before" }
    );

    if (!lockedJob) {
        const existingJob = await Job.findById(jobId);

        if (!existingJob) {
            throw createHttpError(404, "Job not found");
        }

        if (existingJob.retryInProgress || existingJob.pendingRetryToken) {
            throw createHttpError(409, "Job retry is already in progress");
        }

        if (existingJob.status !== "FAILED") {
            throw createHttpError(409, "Only FAILED jobs can be retried");
        }

        if (existingJob.manualRetryCount >= MAX_MANUAL_RETRIES) {
            throw createHttpError(409, "Manual retry limit exhausted");
        }

        throw createHttpError(409, "Job is not eligible for retry");
    }

    const previousState = {
        attempts: lockedJob.attempts,
        error: lockedJob.error
    };

    let bullJob;
    let bullState;

    // Phase 1: Pre-invocation checks (safe to restore previous state if any step fails).
    try {
        bullJob = await csvImportQueue.getJob(jobId);

        if (!bullJob) {
            throw createHttpError(
                409,
                "Associated BullMQ job not found; cannot retry legacy or unqueued job"
            );
        }

        bullState = await bullJob.getState();

        if (bullState !== "failed") {
            throw createHttpError(
                409,
                `BullMQ job is in '${bullState}' state and cannot be retried`
            );
        }
    } catch (preError) {
        try {
            await restorePreRetryState(jobId, retryToken, previousState);
        } catch (_) {
            // Secondary restore error already logged; preserve original preError.
        }
        throw preError;
    }

    // Phase 2: Invoke bullJob.retry(). Any error here has an ambiguous Redis outcome.
    try {
        await bullJob.retry("failed", {
            resetAttemptsMade: true,
            resetAttemptsStarted: true
        });
    } catch (retryError) {
        try {
            const reconciliation = await reconcilePendingRetry(
                jobId,
                retryToken,
                previousState
            );
            if (reconciliation.scheduled) {
                return reconciliation.job;
            }
            // Confirmed BullMQ state is still 'failed' and pre-retry state was restored.
            throw retryError;
        } catch (reconcileError) {
            if (reconcileError === retryError) {
                throw retryError;
            }
            console.error(
                `CRITICAL: Ambiguous BullMQ retry outcome for job ${jobId} and reconciliation failed:`,
                reconcileError
            );
            throw retryError;
        }
    }

    // Phase 3: BullMQ retry succeeded; finalize MongoDB state.
    try {
        return await finalizeScheduledRetry(jobId, retryToken);
    } catch (dbError) {
        console.error(
            `CRITICAL: BullMQ retry succeeded for job ${jobId} but MongoDB state update failed:`,
            dbError
        );
        throw dbError;
    }
}

module.exports = {
    createJob,
    getJobById,
    listJobs,
    getJobErrors,
    retryJob,
    reconcilePendingRetry
};