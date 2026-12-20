function createBatches(records, batchSize) {
    const batches = [];

    for (let i = 0; i < records.length; i += batchSize) {
        const batch = records.slice(i, i + batchSize);

        batches.push(batch);
    }

    return batches;
}

module.exports = {createBatches};