const {createBatches} = require("../../src/utils/createBatches");

const records = [1, 2, 3, 4, 5, 6, 7];

const batchSize = 2;

const batches = createBatches(records, batchSize);

console.log("Created batches:");
console.log(batches);

console.log("Total batches:", batches.length);