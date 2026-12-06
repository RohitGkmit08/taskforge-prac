require("dotenv").config();

require("./worker/csvImport.worker.js");

console.log("taskforge workser has started")

/**
1. Producer - csvImportQueue.add() submitted a job.

2. Redis - Stored the job in csv-import-queue.

3. Worker - Picked up job 11.

4. Processor function - Executed your callback and printed Received job: 11.

 */