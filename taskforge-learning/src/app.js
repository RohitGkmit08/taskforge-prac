// this is where we assemble our express application 
const express = require("express");

const app = express();
const jobRoutes = require("./routes/jobRoutes.js");

app.use(express.json());

app.get("/", (req, res) => {
    res.send("taskforge API is running")
});

app.use("/jobs", jobRoutes);

// 404 handler for unmatched routes.
app.use((req, res) => {
    return res.status(404).json({
        message: "Route not found"
    });
});

// Centralized Express error-handling middleware.
app.use((err, req, res, next) => {
    if (res.headersSent) {
        return next(err);
    }

    if (err.type === "entity.parse.failed") {
        return res.status(400).json({
            message: "Invalid JSON payload"
        });
    }

    console.error("Unhandled request error:", err);

    const status =
        Number.isInteger(err.status) && err.status >= 400 && err.status < 500
            ? err.status
            : 500;

    const message =
        status < 500 && err.message
            ? err.message
            : "Internal server error";

    return res.status(status).json({ message });
});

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