const mongoose = require("mongoose");

const TEST_MONGO_URI = process.env.TEST_MONGO_URI;

const mode = process.env.WORKER_MODE;
const targetJobId = process.env.TARGET_MONGO_JOB_ID;

async function main() {
    await mongoose.connect(TEST_MONGO_URI);

    const ImportedRecord = require("../../src/models/ImportedRecord");

    if (mode === "crash-after-first-batch") {
        const originalBulkWrite =
            ImportedRecord.bulkWrite.bind(ImportedRecord);

        let notified = false;

        ImportedRecord.bulkWrite = async function (ops, ...rest) {
            const result = await originalBulkWrite(ops, ...rest);

            const firstOpJobId =
                ops[0]?.updateOne?.filter?.jobId;

            if (
                !notified &&
                String(firstOpJobId) === String(targetJobId)
            ) {
                notified = true;

                process.send?.({
                    type: "batch-persisted",
                    count: ops.length
                });

                // Keep the processor active until the parent kills us.
                await new Promise(() => {});
            }

            return result;
        };
    }

    const { createCsvImportWorker } = require("../../src/workers/csvImport.worker");
    const worker = createCsvImportWorker();

    worker.on("error", (error) => {
        console.error("Child worker error:", error);
    });

    await worker.waitUntilReady();

    process.send?.({ type: "ready" });

    process.on("message", async (message) => {
        if (message?.type === "shutdown") {
            await worker.close();
            await mongoose.disconnect();
            process.exit(0);
        }
    });
}

main().catch((error) => {
    console.error("Child worker startup failed:", error);
    process.exit(1);
});
