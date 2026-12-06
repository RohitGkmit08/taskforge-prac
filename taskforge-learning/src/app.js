// this is where we assemble our express application 
const express = require("express");

const app = express();
const jobRoutes = require("./routes/jobRoutes.js");

app.use(express.json());

app.get("/", (req, res) => {
    res.send("taskforge API is running")
});

app.use("/jobs", jobRoutes);

module.exports = app;

/**
 *  Why we use middleware express.json() ? 

When client sends - 
POST /jobs
Content-Type: application/json, with the body:
{
  "type": "CSV_IMPORT",
  "payload": {
    "filePath": "/uploads/users.csv"
  }
}
The request body arrives as data in the HTTP request stream. 
Express needs middleware to parse that incoming data into a JavaScript object.
That's why app.use(express.json()).

Client sends post request --> express.json() --> router --> controller.
 */