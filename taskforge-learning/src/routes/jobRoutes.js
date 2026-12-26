/**
what is express.router() ? 
It creates a separate router instance. 
It is a method that creates a modular, mountable "mini-application" containing its own routes and middleware. 
Your app will still work without it if you attach routes directly to the main app object, though your code can quickly get messy and harder to maintain as it grows
 */

const express = require("express");
const router = express.Router();

const jobController = require("../controllers/jobController.js");

router.post("/", jobController.createJob);
router.get("/", jobController.listJobs);
router.post("/:id/retry", jobController.retryJob);
router.get("/:id/errors", jobController.getJobErrors);
router.get("/:id", jobController.getJobById);

module.exports = router;
