function createBatches(records, batchSize) {
    const batches = [];

    for (let i = 0; i < records.length; i += batchSize) {
        const batch = records.slice(i, i + batchSize);
        // slice() divides an array into smaller arrays. It does not modify the original array.

        batches.push(batch);
    }

    return batches;
}

module.exports = {createBatches};

/**
const records = [1, 2, 3, 4, 5, 6, 7];
const batchSize = 3;

Iteration	i	records.slice(i, i + 3)
1	        0	           [1, 2, 3]
2	        3	           [4, 5, 6]
3	        6	              [7]

[
    [1, 2, 3],
    [4, 5, 6],
    [7]
]
 */
