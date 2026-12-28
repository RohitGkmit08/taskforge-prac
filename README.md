# TaskForge

A Node.js background job processing platform built with **Express 5**, **MongoDB (Mongoose)**, **Redis (ioredis)**, and **BullMQ**.

## Project Structure

```text
.
├── .gitignore
├── README.md
└── taskforge-learning
    ├── .env.example                     # Example environment configuration
    ├── package.json
    ├── package-lock.json
    ├── docs
    │   ├── csv-import-reliability-tests.md
    │   ├── failure-recovery.md
    │   └── notes/                       # Architecture & learning notes
    ├── scripts                          # Standalone manual/smoke-test scripts
    │   ├── test-bullmq.js
    │   ├── test-csv-parser.js
    │   ├── test-idempotency.js
    │   ├── test-job.js
    │   ├── test-redis-connection.js
    │   ├── test-redis.js
    │   └── test-stream.js
    ├── src
    │   ├── app.js                       # Express app, routes, 404 & JSON error middleware
    │   ├── server.js                    # API server entry point (MongoDB + Express)
    │   ├── config
    │   │   ├── db.js                    # Mongoose connection using MONGO_URI
    │   │   └── redis.js                 # Shared ioredis client using REDIS_HOST and REDIS_PORT
    │   ├── controllers
    │   │   └── jobController.js         # Request validation & HTTP handlers for /jobs
    │   ├── models
    │   │   ├── ImportError.js           # Invalid CSV row error records
    │   │   ├── ImportedRecord.js        # Persisted valid CSV records (keyed by jobId + id)
    │   │   └── Job.js                   # Mongoose Job schema, retry state & indexes
    │   ├── queues
    │   │   └── csvImport.queue.js       # BullMQ Queue ("csv-import-queue")
    │   ├── routes
    │   │   └── jobRoutes.js             # Express router mounted at /jobs
    │   ├── services
    │   │   ├── csvImportService.js      # CSV parsing, batching, idempotent persistence & checkpoints
    │   │   └── jobService.js            # Job creation, inspection, and manual retry orchestration
    │   ├── utils
    │   │   ├── createBatches.js         # Batch chunking helper
    │   │   └── pagination.js            # Strict query-parameter pagination parser
    │   ├── validators
    │   │   └── csvValidator.js          # CSV row validation
    │   └── workers
    │       ├── csvImport.worker.js      # BullMQ Worker factory (createCsvImportWorker)
    │       └── workerRunner.js          # Worker entry point & graceful shutdown
    └── test
        ├── fixtures
        │   ├── sample-recovery.csv
        │   └── sample.csv
        ├── helpers
        │   ├── graceful-shutdown-preload.js
        │   └── stalled-worker.js
        ├── integration
        │   ├── test-bson-fix.integration.js
        │   └── test-manual-retry.integration.js
        └── unit
            ├── test-batches.js
            ├── test-csv-validator.js
            ├── test-express-errors.js
            ├── test-job-creation.js
            ├── test-job-inspection.js
            └── test-job-retry.js
```

## Tech Stack

- **Runtime / Framework:** Node.js, Express `^5.3.0`
- **Database:** MongoDB via Mongoose `^9.13.2`
- **Queue & Broker:** BullMQ `^6.7.12` + Redis via `ioredis` `^6.1.1`
- **CSV Parsing:** `csv-parser` `^3.2.1`
- **Config / Dev:** `dotenv` `^18.0.10`, `nodemon` `^3.1.14`

## Prerequisites

- **Node.js** and **npm**
- A running **MongoDB** instance
- A running **Redis** instance

## Setup

1. Move into the project directory and install dependencies:

   ```bash
   cd taskforge-learning
   npm install
   ```

2. Create a `.env` file inside `taskforge-learning/` (see `.env.example`):

   ```bash
   cp .env.example .env
   ```

   Default variables in `.env.example`:

   ```env
   PORT=3000
   MONGO_URI=mongodb://127.0.0.1:27017/taskforge
   REDIS_HOST=127.0.0.1
   REDIS_PORT=6379
   ```

## Running the Project

### API Server

From `taskforge-learning/`:

```bash
# Development (with nodemon)
npm run dev

# Production
npm start
```

The server listens on `PORT` (defaults to `3000`).

### BullMQ Worker

In a separate terminal from `taskforge-learning/`:

```bash
npm run worker
```

This runs `src/workers/workerRunner.js`, which starts the CSV import worker (`concurrency: 2`) and handles graceful shutdown signals.

## API Endpoints

All unmatched routes return `404` JSON (`{ "message": "Route not found" }`), malformed JSON request bodies return `400` JSON (`{ "message": "Invalid JSON payload" }`), and unhandled 5xx errors return `500` JSON (`{ "message": "Internal server error" }`).

### `GET /`

Health check endpoint. Returns `200 OK`:

```text
taskforge API is running
```

### `POST /jobs`

Validates the request body, creates a MongoDB `Job` document (`status: "QUEUED"`), and submits it to BullMQ (`csv-import-queue`) using the MongoDB `_id` as the BullMQ `jobId` with 3 automatic attempts and a 2-second fixed backoff. If queue submission fails, the MongoDB `Job` is marked `FAILED` while preserving the primary error.

**Request Body:**

```json
{
  "type": "CSV_IMPORT",
  "payload": {
    "filePath": "test/fixtures/sample.csv"
  }
}
```

- `type` *(required)*: non-empty string; currently supports `"CSV_IMPORT"`.
- `payload` *(required)*: non-null, non-array JSON object.
- `payload.filePath` *(required)*: non-empty string.

**Example `curl` Request:**

```bash
curl -i -X POST http://localhost:3000/jobs \
  -H "Content-Type: application/json" \
  -d '{"type":"CSV_IMPORT","payload":{"filePath":"test/fixtures/sample.csv"}}'
```

**Responses:**
- `201 Created`: `{ job, message: "a new job created" }`
- `400 Bad Request`: invalid `type`, `payload`, `payload.filePath`, malformed JSON, or Mongoose `ValidationError`
- `500 Internal Server Error`: queue submission or unexpected database failure

### `GET /jobs`

Returns a paginated list of jobs sorted by `createdAt: -1, _id: -1` (excludes `payload` and `__v`).

**Query Parameters:**
- `page` *(optional)*: positive integer, default `1`
- `limit` *(optional)*: integer `1`–`100`, default `20`
- `status` *(optional)*: `"QUEUED" | "PROCESSING" | "COMPLETED" | "FAILED"`
- `type` *(optional)*: `"CSV_IMPORT"`

**Responses:**
- `200 OK`: `{ jobs, pagination: { page, limit, total, totalPages } }`
- `400 Bad Request`: invalid query parameters
- `500 Internal Server Error`: database error

### `GET /jobs/:id`

Fetches a single `Job` document by MongoDB ObjectId.

**Responses:**
- `200 OK`: `{ job }`
- `400 Bad Request`: invalid ObjectId (`{ message: "Invalid job id" }`)
- `404 Not Found`: `{ message: "Job not found" }`
- `500 Internal Server Error`: database error

### `GET /jobs/:id/errors`

Returns paginated `ImportError` records for a job, sorted by `rowNumber: 1`.

**Query Parameters:**
- `page` *(optional)*: positive integer, default `1`
- `limit` *(optional)*: integer `1`–`100`, default `50`

**Responses:**
- `200 OK`: `{ jobId, errors, pagination: { page, limit, total, totalPages } }`
- `400 Bad Request`: invalid job ID or pagination parameters
- `404 Not Found`: parent job not found
- `500 Internal Server Error`: database error

### `POST /jobs/:id/retry`

Manually retries a permanently `FAILED` job up to a maximum of **3** manual retry cycles (`manualRetryCount`). Uses an atomic lock (`retryInProgress`) and `pendingRetryToken` reconciliation to prevent duplicate retries and race conditions between the API and worker.

**Responses:**
- `200 OK`: `{ job, message: "Job scheduled for retry" }`
- `400 Bad Request`: invalid job ID
- `404 Not Found`: job not found
- `409 Conflict`: job is not `FAILED`, manual retry limit (3) is exhausted, another retry is in progress, or BullMQ job cannot be retried (e.g. legacy unlinked job)
- `500 Internal Server Error`: BullMQ or database failure

## Job Schema (`src/models/Job.js`)

| Field | Type | Constraints / Default |
| --- | --- | --- |
| `type` | `String` | Required, enum: `["CSV_IMPORT"]` |
| `status` | `String` | Required, enum: `["QUEUED", "PROCESSING", "COMPLETED", "FAILED"]`, default: `"QUEUED"` |
| `payload` | `Mixed` | Required |
| `progress` | `Number` | Default: `0`, min: `0`, max: `100` |
| `attempts` | `Number` | Default: `0`, min: `0` |
| `result` | `Mixed` | Default: `null` |
| `error` | `String` | Default: `null` |
| `checkpoint` | `Number` | Default: `0`, min: `0` |
| `manualRetryCount` | `Number` | Default: `0`, min: `0` |
| `retryInProgress` | `Boolean` | Default: `false` |
| `pendingRetryToken` | `String` | Default: `null` |
| `createdAt` / `updatedAt` | `Date` | Automatically managed (`timestamps: true`) |

Indexes: `{ createdAt: -1, _id: -1 }` and `{ status: 1, createdAt: -1, _id: -1 }`.

## Testing

Run tests from `taskforge-learning/`:

```bash
# Run syntax check + unit tests (does not require live MongoDB/Redis)
npm test
# or
npm run test:unit

# Run integration tests (requires running MongoDB and Redis)
npm run test:integration

# Run unit tests followed by integration tests
npm run test:all
```

### Manual Smoke Scripts

Standalone scripts live in `taskforge-learning/scripts/` (run from `taskforge-learning/`):

```bash
node scripts/test-job.js
node scripts/test-redis-connection.js
node scripts/test-redis.js
node scripts/test-bullmq.js
node scripts/test-csv-parser.js
node scripts/test-idempotency.js
node scripts/test-stream.js
```

## Documentation

- [Failure Recovery](taskforge-learning/docs/failure-recovery.md) — architecture, checkpointing, idempotency, retries, and concurrent execution
- [CSV Import Reliability Tests](taskforge-learning/docs/csv-import-reliability-tests.md) — reliability and crash-recovery test results
