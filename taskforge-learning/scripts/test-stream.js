const fs = require("fs");
const path = require("path");

const filePath = path.resolve(__dirname, "../test/fixtures/sample.csv");
const stream = fs.createReadStream(filePath, { 
    encoding: "utf8" , 
    highWaterMark:50
});

stream.on("data", (chunk) => {
    console.log("Received chunk:");
    console.log(chunk.toString());
    console.log("Chunk size:", chunk.length);
});

stream.on("end", () => {
    console.log("Finished reading file");
});

stream.on("error", (error) => {
    console.error("Error:", error.message);
});