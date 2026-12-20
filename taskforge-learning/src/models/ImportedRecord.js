/**
validated CSV records currently look like this:
{
    id: "1",
    name: "Alice",
    email: "alice@example.com",
    age: 25
}

So, we use the following schema 
 */

const mongoose = require("mongoose");

const importedRecordSchema = new mongoose.Schema(
    {
        jobId: {
            type: mongoose.Schema.Types.ObjectId,
            ref: "Job",
            required: true
        },

        id: {
            type: String,
            required: true
        },

        name: {
            type: String,
            required: true
        },

        email: {
            type: String,
            required: true
        },

        age: {
            type: Number,
            required: true
        }
    },
    {
        timestamps: true
    },
);

/**
why compound index - we want to prevent duplicate records within the same import job,not prevent a record ID from appearing in every job.
jobId - indentifies the import job, id - identifies the record inside the CSV.
the requirement is - A particular CSV record should only be imported once within a particular import job. But that same record ID may exist in another job.That's precisely why we use { jobId: 1, id: 1 }.

to create an index on jobId. A compound index uses multiple fields together:{ jobId: 1, id: 1 }
here "1" = including that field in ascending order
*/
   
importedRecordSchema.index(
    { jobId: 1, id: 1 },
    {unique: true}
 )

/**
 Imagine our actual CSV import worker successfully inserts 2,500 records, then crashes.
When it retries, it might attempt to insert some of those records again.
The unique index prevents those duplicate records from being stored.
 */
module.exports = mongoose.model("ImportedRecord",importedRecordSchema);