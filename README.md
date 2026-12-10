# TaskForge

A Node.js background job processing learning project built with **Express 5**, **MongoDB (Mongoose)**, **Redis (ioredis)**, and **BullMQ**.

## Project Structure

```text
.
├── .gitignore
├── README.md
└── taskforge-learning
    ├── PWQ.txt                          # Producer-Queue-Worker (BullMQ) architecture notes
    ├── package.json
    ├── package-lock.json
    ├── src
    │   ├── app.js                       # Express app setup, JSON middleware, and route mounting
    │   ├── server.js                    # API server entry point (connects MongoDB, starts Express)
    │   ├── worker.js                    # BullMQ worker entry point
    │   ├── config
    │   │   ├── db.js                    # Mongoose connection using MONGO_URI
    │   │   └── redis.js                 # Shared ioredis client using REDIS_HOST and REDIS_PORT
    │   ├── controllers
    │   │   └── jobController.js         # Request validation & error handling for POST /jobs
    │   ├── models
    │   │   └── Job.js                   # Mongoose Job schema (CSV_IMPORT, status tracking, timestamps)
    │   ├── queue
    │   │   └── csvImport.queue.js       # BullMQ Queue ("csv-import-queue")
    │   ├── routes
    │   │   └── jobRoutes.js             # Express router mounted at /jobs
    │   ├── service
    │   │   └── jobService.js            # Persists Job documents in MongoDB
    │   └── worker
    │       └── csvImport.worker.js      # BullMQ Worker listening on "csv-import-queue"
    └── test
        ├── test-bullmq.js               # Adds a sample job to csv-import-queue
        ├── test-job.js                  # Tests Job model creation in MongoDB
        ├── test-redis-connection.js     # Tests Redis ping via src/config/redis.js
        └── test-redis.js                # Tests direct ioredis set/get on 127.0.0.1:6379
```

## Tech Stack

- **Runtime / Framework:** Node.js, Express `^5.3.0`
- **Database:** MongoDB via Mongoose `^9.13.2`
- **Queue & Broker:** BullMQ `^6.7.12` + Redis via `ioredis` `^6.1.1`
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

2. Create a `.env` file inside `taskforge-learning/`:

   ```env
   PORT=3000
   MONGO_URI=your_mongodb_connection_string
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
node src/worker.js
```

## API Endpoints

### `GET /`

Health check endpoint. Returns:

```text
taskforge API is running
```

### `POST /jobs`

Validates the request body and creates a new job document in MongoDB with `status: "QUEUED"`.

**Request Body:**

```json
{
  "type": "CSV_IMPORT",
  "payload": {
    "filePath": "/uploads/users.csv"
  }
}
```

- `type` *(required)*: currently supports `"CSV_IMPORT"`.
- `payload` *(required)*: must be a non-null, non-array JSON object.

**Example `curl` Request:**

```bash
curl -i -X POST http://localhost:3000/jobs \
  -H "Content-Type: application/json" \
  -d '{"type":"CSV_IMPORT","payload":{"filePath":"/uploads/users.csv"}}'
```

**Responses:**
- `201 Created`: returns `{ job, message: "a new job created" }`.
- `400 Bad Request`: missing/invalid `type` or `payload`, or Mongoose `ValidationError`.
- `500 Internal Server Error`: unexpected server/database error.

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
| `createdAt` / `updatedAt` | `Date` | Automatically managed (`timestamps: true`) |

## Manual Test Scripts

Run any of the standalone test scripts from `taskforge-learning/`:

```bash
# Test Job model creation in MongoDB using .env config
node test/test-job.js

# Test Redis connectivity using .env config
node test/test-redis-connection.js

# Test direct Redis set/get (127.0.0.1:6379)
node test/test-redis.js

# Enqueue a test BullMQ job to csv-import-queue
node test/test-bullmq.js
```

## Current Implementation Notes

- `POST /jobs` currently persists jobs to MongoDB via `jobService.createJob`; enqueuing created jobs onto `csvImportQueue` and updating MongoDB job status inside `csvImport.worker.js` are the next integration steps.
- `csvImport.worker.js` currently logs received BullMQ jobs (`queueJob.id` and `queueJob.data`) and completion events.
- See `taskforge-learning/PWQ.txt` for Producer–Queue–Worker notes and how BullMQ queue jobs (`queueJob`) map to MongoDB `Job` documents.
