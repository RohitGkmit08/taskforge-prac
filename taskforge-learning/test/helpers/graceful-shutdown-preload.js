// Test-only --require preload for Test F.
// Synchronizes SIGTERM delivery with an active job in src/worker/workerRunner.js
// without modifying production worker or runner code.

const ImportedRecord = require("../../src/models/ImportedRecord");

const targetJobId = process.env.TARGET_MONGO_JOB_ID;
const originalBulkWrite = ImportedRecord.bulkWrite.bind(ImportedRecord);

let intercepted = false;

ImportedRecord.bulkWrite = async function (ops, ...rest) {
    const result = await originalBulkWrite(ops, ...rest);

    const firstOpJobId = ops[0]?.updateOne?.filter?.jobId;

    if (!intercepted && String(firstOpJobId) === String(targetJobId)) {
        intercepted = true;

        await new Promise((resolve) => {
            process.once("SIGTERM", resolve);
            process.send?.({
                type: "batch-persisted",
                count: ops.length
            });
        });
    }

    return result;
};
