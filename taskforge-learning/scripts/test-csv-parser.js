const fs = require("fs");
const csv = require("csv-parser");
const path = require("path");

const filePath = path.resolve(__dirname, "../test/fixtures/sample.csv");

const stream = fs.createReadStream(filePath);

stream
    .pipe(csv())
    .on("data", (row) => {
        console.log("Parsed row:", row);
    })
    .on("end", () => {
        console.log("CSV parsing completed");
    })
    .on("error", (error) => {
        console.error("Error:", error.message);
    });