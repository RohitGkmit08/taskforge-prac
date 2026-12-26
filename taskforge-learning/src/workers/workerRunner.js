require("dotenv").config();

const mongoose = require("mongoose");
const connection = require("../config/redis");

const STATE = {
    STARTING: "STARTING",
    RUNNING: "RUNNING",
    SHUTTING_DOWN: "SHUTTING_DOWN",
    STOPPED: "STOPPED"
};

let state = STATE.STARTING;
let worker = null;
let startupPromise = null;
let shutdownPromise = null;
let cleanupPromise = null;

async function startWorker() {
    try {
        const mongoURI = process.env.MONGO_URI;

        if (!mongoURI) {
            throw new Error("MONGO_URI is not defined");
        }

        await mongoose.connect(mongoURI);
        console.log("Worker MongoDB connected");

        // Do not instantiate the BullMQ worker if shutdown already began during connect.
        if (state === STATE.SHUTTING_DOWN || state === STATE.STOPPED) {
            console.log("Shutdown requested during startup; skipping worker creation");
            return;
        }

        const { createCsvImportWorker } = require("./csvImport.worker");
        const importedWorker = createCsvImportWorker();
        importedWorker.on("error", (error) => {
            console.error("Worker error:", error);
        });
        worker = importedWorker;

        await worker.waitUntilReady();

        if (state === STATE.STARTING) {
            state = STATE.RUNNING;
            console.log("TaskForge worker is ready");
        }
    } catch (error) {
        console.error("Worker startup failed:", error);
        process.exitCode = 1;

        // If shutdown is already running, it will await startupPromise and run cleanupResources().
        if (state !== STATE.SHUTTING_DOWN && state !== STATE.STOPPED) {
            try {
                await cleanupResources();
            } catch (cleanupError) {
                console.error("Startup cleanup failed:", cleanupError);
            }
        }
    }
}

function cleanupResources() {
    if (cleanupPromise) {
        return cleanupPromise;
    }

    cleanupPromise = (async () => {
        let firstError = null;

        try {
            if (worker) {
                await worker.close();
                console.log("BullMQ worker closed");
            }
        } catch (error) {
            firstError = error;
        }

        try {
            if (connection.status !== "end") {
                await connection.quit();
            }
        } catch (error) {
            if (!firstError) firstError = error;
        } finally {
            try {
                if (mongoose.connection.readyState !== 0) {
                    await mongoose.disconnect();
                }
            } catch (error) {
                if (!firstError) firstError = error;
            }
        }

        state = STATE.STOPPED;

        if (firstError) {
            throw firstError;
        }
    })();

    return cleanupPromise;
}

function shutdown(signal) {
    if (shutdownPromise) {
        return shutdownPromise;
    }

    state = STATE.SHUTTING_DOWN;
    console.log(`${signal} received. Starting graceful shutdown...`);

    shutdownPromise = (async () => {
        try {
            if (startupPromise) {
                await startupPromise.catch(() => {});
            }

            await cleanupResources();

            console.log("Graceful shutdown completed");
            if (process.exitCode === undefined) {
                process.exitCode = 0;
            }
        } catch (error) {
            console.error("Graceful shutdown failed:", error);
            process.exitCode = 1;
        }
    })();

    return shutdownPromise;
}

process.once("SIGTERM", () => shutdown("SIGTERM"));
process.once("SIGINT", () => shutdown("SIGINT"));

startupPromise = startWorker();
