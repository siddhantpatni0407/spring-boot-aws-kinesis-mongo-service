# spring-boot-aws-kinesis-mongo-service

A small Spring Boot service for **learning how a Kinesis consumer works**. It reads JSON events from an **AWS Kinesis** stream with the **Kinesis Client Library (KCL)** and stores them in **MongoDB**. It shows the building blocks of a production stream consumer (KCL, DynamoDB lease table, checkpoints, idempotent MongoDB writes) with as little code as possible, so you can read all of it in one sitting.

Everything runs on your machine through Docker. **LocalStack** pretends to be AWS, so you need no AWS account.

## Contents

1. [What you get](#1-what-you-get)
2. [URLs, ports and endpoints](#2-urls-ports-and-endpoints)
3. [Key concepts (read this first if Kinesis is new)](#3-key-concepts-read-this-first-if-kinesis-is-new)
4. [How the application works](#4-how-the-application-works)
5. [Project layout](#5-project-layout)
6. [Build and run](#6-build-and-run)
7. [Test it step by step](#7-test-it-step-by-step)
8. [Versions and how to change them](#8-versions-and-how-to-change-them)
9. [Security](#9-security)
10. [Configuration reference](#10-configuration-reference)
11. [Logging](#11-logging)
12. [Liquibase (MongoDB schema)](#12-liquibase-mongodb-schema)
13. [mongo-express (browse the database)](#13-mongo-express-browse-the-database)
14. [Code style](#14-code-style)
15. [What this demo simplifies compared with production](#15-what-this-demo-simplifies-compared-with-production)
16. [Troubleshooting](#16-troubleshooting)
17. [Verification status](#17-verification-status)

---

## 1. What you get

| | |
|---|---|
| **Service name** | `spring-boot-aws-kinesis-mongo-service` (folder, `spring.application.name`, jar name) |
| **Java package** | `com.sid.app.kinesis` |
| **Language / runtime** | Java 21 (compiled with `--release 21`, any JDK 21+ can build it) |
| **Framework** | Spring Boot 4.2.1 (Spring Framework 7.1, embedded Tomcat 11, Jackson 3) |
| **Stream consumer** | Amazon Kinesis Client Library (KCL) 3.6.0 |
| **Database** | MongoDB 7 (Docker image) |
| **Schema management** | Liquibase 4.28.0 + `liquibase-mongodb` extension |
| **Boilerplate** | Lombok (`@Slf4j`, `@RequiredArgsConstructor`, `@Getter`, `@Builder`) |
| **Build** | Gradle 8.14.3 wrapper, all versions in `gradle.properties` |
| **Fake AWS for local use** | LocalStack 4.1.1 (Kinesis, DynamoDB, CloudWatch) |

In one sentence: **you send a device event to the REST API, the service puts it into Kinesis, a KCL consumer inside the same service reads it back from Kinesis, stores it in MongoDB, and then confirms its progress (checkpoint).** Reading the result is another REST call that only touches MongoDB.

---

## 2. URLs, ports and endpoints

### 2.1 Where everything runs

| What | URL / address | Notes |
|---|---|---|
| **Application (REST API)** | http://localhost:8080 | Port changes with `SERVER_PORT`. |
| **Health check** | http://localhost:8080/actuator/health | `{"status":"UP"}` (includes MongoDB). |
| **mongo-express** (browse MongoDB) | http://localhost:8081 | No login. Shows the Docker MongoDB. See [section 13](#13-mongo-express-browse-the-database). |
| **MongoDB from your machine** (Docker) | `mongodb://localhost:27018/device_details_db` | Use this in MongoDB Compass or when you run the app from the IDE. Host port is **27018** on purpose. |
| **MongoDB inside Docker** (app container) | `mongodb://mongo:27017/device_details_db` | Set automatically by `docker-compose.yml`. |
| **MongoDB default of the app** | `mongodb://localhost:27018/device_details_db` | Used when `MONGODB_URI` is not set. It is the Docker MongoDB, so the app started from the IDE and mongo-express use the same database. For a MongoDB installed on your machine set `MONGODB_URI=mongodb://localhost:27017/device_details_db`. |
| **LocalStack** (fake AWS) | http://localhost:4566 | Health: http://localhost:4566/_localstack/health |
| **Kinesis stream** | `demo-device-events` | Created automatically at startup (1 shard). |
| **DynamoDB lease table** | `kinesis-demo-consumer` | KCL creates it. Holds shard leases and checkpoints. |
| **Log file** | `logs/app.log` | Next to the project (Docker: mounted from the container). |

### 2.2 REST endpoints

Base URL `http://localhost:8080`. No authentication (local demo only, see [section 9.3](#93-security-of-the-application-itself)). Every response carries an `X-Request-Id` header that also appears in the log line of that request.

| Method | URL | Purpose | Success | Errors |
|---|---|---|---|---|
| `POST` | `/api/publish` | Send **one event into Kinesis** (what a device does). Only `deviceId` is required. | `202` | `400` no deviceId or invalid JSON, `503` Kinesis disabled |
| `POST` | `/api/publish/raw?partitionKey=bad` | Send **any text** into Kinesis, unvalidated. Simulates a broken producer. | `202` | `503` Kinesis disabled |
| `GET` | `/api/events?limit=20` | **Stored devices**: one entry per device with its latest state, most recently updated first. `limit` 1 to 200. | `200` | |
| `GET` | `/api/devices/{deviceId}/events?limit=20` | The stored state of **one device** (a list with one entry, empty when the device is unknown). | `200` | |
| `GET` | `/api/failed` | Records the consumer **could not process** (dead letter). | `200` | |
| `GET` | `/api/stats` | Counters: `storedEvents` = number of documents in `device_events` (= number of **devices**, one document per device), `failedRecords`. | `200` | |
| `GET` | `/actuator/health` | Health of the service and MongoDB. | `200` | `503` when DOWN |

An unknown URL returns `404`, a wrong HTTP method `405`, an unexpected server problem `500` with a short JSON message (details only in the log).

**Request and response examples**

```powershell
# 1. Publish an event (writes to Kinesis, NOT directly to MongoDB)
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/publish -ContentType "application/json" `
  -Body '{"deviceId":"TAG-1001","latitude":47.1415,"longitude":9.5215,"batteryLevel":87}'
```
```json
{
  "message": "Sent to Kinesis. The consumer will store it in MongoDB shortly.",
  "shardId": "shardId-000000000000",
  "sequenceNumber": "49660123456789012345678901234567890123456789012345678901"
}
```

Event fields (all optional except `deviceId`; missing ones are filled in):

| Field | Type | Default | Meaning |
|---|---|---|---|
| `deviceId` | text | required | Which device sent it. Also the **partition key**. |
| `eventId` | text | random UUID | Id of this event. Stored as a normal field. The MongoDB `_id` is the `deviceId`, not the `eventId`. |
| `type` | text | `GEOLOCATION` | Kind of event. |
| `latitude`, `longitude` | decimal | empty | Position. |
| `batteryLevel` | integer | empty | Battery in percent. |
| `timestamp` | ISO-8601 | now | When the device says it happened, for example `2026-12-20T10:15:30Z`. Decides which event is **newer**: an event older than the stored one is ignored. |

```powershell
# 2. Read what the consumer stored (a moment later)
Invoke-RestMethod http://localhost:8080/api/events?limit=5
```
```json
[
  {
    "id": "5d1c3f6e-0a53-4c29-9b8e-2f0d2a0b7c11",
    "deviceId": "TAG-1001",
    "type": "GEOLOCATION",
    "latitude": 47.1415,
    "longitude": 9.5215,
    "batteryLevel": 87,
    "eventTimestamp": "2026-12-20T10:15:30Z",
    "receivedAt": "2026-12-20T10:15:31.204Z",
    "shardId": "shardId-000000000000",
    "sequenceNumber": "49660123456789012345678901234567890123456789012345678901",
    "createdAt": "2026-12-20T10:15:31.210Z",
    "updatedAt": "2026-12-20T10:15:31.210Z"
  }
]
```

```powershell
Invoke-RestMethod http://localhost:8080/api/stats      # {"storedEvents":1,"failedRecords":0}   (storedEvents = number of devices)
```

`receivedAt - eventTimestamp` is the delay between the device and MongoDB. `shardId` and `sequenceNumber` show where in Kinesis the event came from. `createdAt` is when the event was stored for the first time and never changes, `updatedAt` is the last time it was written (see [4.10](#410-audit-timestamps-created_at-and-updated_at)).

---

## 3. Key concepts (read this first if Kinesis is new)

| Term | Plain explanation |
|---|---|
| **Kinesis data stream** | A durable, ordered log where producers append records and consumers read them. Think "a very fast, replayable queue". Records are kept for 24 hours by default, so a consumer that was down can catch up. |
| **Record** | One message in the stream (here: one JSON event, as bytes). |
| **Shard** | A stream is split into shards. A shard is a unit of throughput and of **ordering**. Records of one shard are read in order. More shards = more parallel consumers. |
| **Partition key** | A text the producer attaches to a record. Kinesis hashes it to choose the shard. Same key = same shard = same order. This service uses the `deviceId`, so all events of one device stay in order. |
| **Sequence number** | The position of a record inside its shard. |
| **KCL (Kinesis Client Library)** | A library that runs the consumer for you: finds the shards, shares them fairly between running instances, restarts after failures, and remembers progress. You only write "what to do with a batch of records". |
| **Scheduler** | The KCL engine. One per application instance. Runs on its own thread. |
| **Lease** | "Instance X owns shard Y right now." Stored as a row in a DynamoDB table, renewed regularly. If an instance dies, another one takes the lease after it expires. This is how several instances share one stream without processing a record twice at the same time. |
| **Checkpoint** | "Everything up to this sequence number is done." Stored in the same DynamoDB table. After a restart KCL resumes right after it. |
| **At-least-once delivery** | If the app crashes after saving but before the checkpoint, the same records are delivered again. Consumers must expect duplicates. |
| **Idempotent write** | Writing the same thing twice has the same result as once. Here the MongoDB `_id` is the `deviceId` and the write is an upsert, so a redelivered event updates the same document again. |
| **Upsert** | "Update if it exists, insert if it does not" in ONE atomic MongoDB operation. This is how a new event of a known device updates its document instead of creating a second one. |
| **Dead letter** | A place for messages that cannot be processed (for example invalid JSON). They are stored for inspection instead of blocking the stream or disappearing. Here: collection `failed_records`. |
| **Liquibase** | A tool that applies versioned schema changes (collections, indexes) and remembers which ones ran. |
| **LocalStack** | A program that imitates AWS services on your computer. |

---

## 4. How the application works

### 4.1 The big picture

```
 You (PowerShell / curl)
   │ 1. POST /api/publish
   ▼
┌─────────────────────────────┐   2. putRecord (partition key = deviceId)
│ DeviceEventController       │ ─────────────────────────────┐
│  └ DeviceEventProducer      │                              ▼
└─────────────────────────────┘                 ┌──────────────────────────┐
                                                │ Kinesis stream            │
                                                │ "demo-device-events"      │
                                                │ (shard 0, shard 1, ...)   │
                                                └─────────────┬────────────┘
                                                              │ 3. KCL polls the shard (GetRecords)
 ┌────────────────────────────────────────────────────────────▼───────────────────────────────┐
 │ This application                                                                           │
 │                                                                                            │
 │  KinesisConsumerLifecycle ── starts ──▶ KCL Scheduler ◀── leases + checkpoints ──▶ DynamoDB│
 │                                              │ one processor per owned shard   "kinesis-   │
 │                                              ▼                                  demo-      │
 │                                  DeviceEventRecordProcessor                     consumer"  │
 │                                              │ 4. processRecords(batch)                    │
 │                                              ▼                                             │
 │                                    DeviceEventService                                      │
 │                          5. parse JSON, validate, save (retry), dead-letter                │
 │                                              │                                             │
 │                          6. only if saved: checkpoint ────────────────────▶ (DynamoDB)     │
 └──────────────────────────────────────────────┼─────────────────────────────────────────────┘
                                                ▼
                                   ┌─────────────────────────┐        ┌───────────────────────┐
                                   │ MongoDB "device_details_db"  │◀───────│ Liquibase (at startup)│
                                   │  device_events          │ schema │ collections + indexes │
                                   │  failed_records         │        └───────────────────────┘
                                   └────────────┬────────────┘
                                                │ 7. read
 You ◀── GET /api/events, /api/stats, /api/failed ┘      (mongo-express shows the same data)
```

### 4.2 Who does what

| Class (`com.sid.app.kinesis...`) | Responsibility |
|---|---|
| `controller.DeviceEventController` | REST endpoints. No business logic, only delegates. |
| `producer.DeviceEventProducer` | Puts an event into Kinesis. **Test helper**, in real life devices do this. |
| `consumer.KinesisConsumerLifecycle` | Builds the KCL configuration and **starts and stops the Scheduler**. Creates the stream locally if missing. |
| `consumer.DeviceEventRecordProcessorFactory` | KCL asks it for a new processor whenever the instance gets a new shard. |
| `consumer.DeviceEventRecordProcessor` | KCL calls it with batches of records. Decides: process, then checkpoint. One instance per shard. |
| `service.DeviceEventService` | Parses JSON, validates, saves to MongoDB with retries, sends bad records to `failed_records`. Knows nothing about Kinesis internals. |
| `model.*` | `DeviceEvent` (the JSON message), `DeviceEventDocument` and `FailedRecordDocument` (what MongoDB stores). Both documents extend `BaseDocument`, which carries `created_at` / `updated_at`. |
| `repository.TimestampedMongoWriter` | **The only place that writes to MongoDB.** Upserts documents and sets `created_at` (first insert only) and `updated_at` (every write). See [4.10](#410-audit-timestamps-created_at-and-updated_at). |
| `repository.*Repository` | Spring Data MongoDB repositories, used for **reading** (queries, counts). |
| `constants.AppConstants` | **All constants in one file**: collection and field names, API paths and JSON keys, log keys, retry/timeout values. See [4.11](#411-constants). |
| `migration.LiquibaseMongoMigration` | Applies the Liquibase changelog at startup. |
| `config.AwsClientsConfig` | The three AWS clients KCL needs (Kinesis, DynamoDB, CloudWatch). LocalStack vs real AWS is decided here. |
| `config.StartupLogger` | Prints the effective configuration once the app is ready. |
| `web.RequestLoggingFilter`, `web.GlobalExceptionHandler` | One log line and an id per request. Turns errors into JSON answers. |

### 4.3 Startup, step by step

1. **Spring Boot starts** and reads `application.yml` (every value can be overridden by an environment variable).
2. `AwsClientsConfig` creates the **Kinesis, DynamoDB and CloudWatch clients**. With `DEMO_AWS_ENDPOINT` set (the default locally) they all talk to LocalStack, with dummy credentials.
3. `LiquibaseMongoMigration` runs the **Liquibase changelog** against MongoDB: creates the collections and indexes that do not exist yet. If this fails, the service stops here with a clear error.
4. Spring finishes creating all beans, then calls `KinesisConsumerLifecycle.start()`:
   1. Checks that the stream exists, **creates it if missing** (local convenience), waits until it is `ACTIVE`. Retries for 30 seconds in case LocalStack is still starting.
   2. Builds the KCL configuration. The *application name* becomes the DynamoDB **lease table name**. The *worker id* (host name + random id) identifies this instance.
   3. Starts the **KCL Scheduler** on a thread called `kcl-scheduler`.
5. The Scheduler **creates the lease table** if needed, lists the shards of the stream and **takes a lease for each shard it is entitled to**. For every shard it asks the factory for a `DeviceEventRecordProcessor` and calls `initialize()`.
   - First start (no checkpoint): reading begins at `TRIM_HORIZON` (oldest record) so you also see events sent before startup. After the first checkpoint it always resumes from the checkpoint.
6. `StartupLogger` prints the configuration. The REST API is now ready.

### 4.4 The life of one event

**Producing (steps 1 to 3 happen in milliseconds)**

1. A client calls `POST /api/publish` with `{"deviceId":"TAG-1001", ...}`.
2. `DeviceEventController` checks that `deviceId` is present and calls `DeviceEventProducer.publish`. It fills in missing fields (`eventId`, `type`, `timestamp`) and converts the event to JSON.
3. The producer calls Kinesis `PutRecord` with **partition key = deviceId**. Kinesis picks the shard and answers with shard id and sequence number, which the API returns as `202 Accepted`.
   *The event is now safe in Kinesis. It is not in MongoDB yet.*

**Consuming (about one second later)**

4. The KCL polls the shard and calls `DeviceEventRecordProcessor.processRecords(batch)` with up to a few hundred records. A batch can contain events of many devices.
5. The processor sets the log context `shard=<id>` and calls `DeviceEventService.processBatch`:
   1. For each record: bytes → text → `DeviceEvent`. `eventId` and `deviceId` must be present.
   2. **Valid** records become `DeviceEventDocument` (with `_id = deviceId`, `eventId`, `receivedAt`, `shardId`, `sequenceNumber`).
    3. Several events of the **same device** in one batch are reduced to the newest one (by `eventTimestamp`).
   3. **Invalid** records (broken JSON, missing ids) go to the `failed_records` collection with the reason. Retrying would never help, so they are parked and the batch continues.
   4. The valid documents are written in one call to `TimestampedMongoWriter`, an **upsert per document** that also sets `created_at` / `updated_at`. If MongoDB fails, the write is retried (3 attempts, growing pause).
6. If the batch is stored, the processor writes a **checkpoint** ("done up to the last record of this batch"). The checkpoint goes after the save, never before: if the app crashed in between, KCL would redeliver the batch instead of losing it.
7. A client calls `GET /api/events`. This reads MongoDB only, Kinesis is not involved.

### 4.5 What happens when something goes wrong

| Situation | What the service does | Result |
|---|---|---|
| Record is not valid JSON or has no `eventId`/`deviceId` | Warning in the log, record saved to `failed_records`, batch continues | Nothing lost, nothing blocked. Check `GET /api/failed`. |
| MongoDB write fails once or twice | Warning, retry after 0.5 s, 1 s | Usually recovers silently. |
| MongoDB write fails 3 times | Error with stack trace, **checkpoint skipped** | After a restart the batch is redelivered. Safe because writes are idempotent. *Limit:* a later successful batch also moves the checkpoint past this one (see section 15). |
| Same event delivered twice (crash, retry) | `_id = deviceId` means the second write updates the same document | Exactly one document, same content. |
| An OLD event arrives after a newer one (late or redelivered) | The write only applies when `eventTimestamp` is the same or newer. Otherwise MongoDB reports "duplicate key", which the writer treats as "stored state is newer" | The newer state is kept. Debug log: `Ignored 1 outdated event(s)`. |
| App crashes or is killed | Lease expires after a short time, another instance (or the restarted one) takes the shard and resumes at the last checkpoint | Events since the last checkpoint are processed again, not lost. |
| App is down for a while | Kinesis keeps the records (24 h) | On restart the consumer catches up. |
| Checkpoint write is throttled or the lease was lost | Warning, skipped | The next successful checkpoint covers it. |
| Kinesis or LocalStack not reachable at startup | Warning every 3 s, 10 attempts, then the service stops with an error | Start LocalStack first (Compose does this for you). |
| Liquibase fails | Error, service does not start | Fix the cause (MongoDB reachable? database name in the URL?). |
| Unexpected error in a REST call | Stack trace in the log, caller gets `500` with a short message | No internals leak to the caller. |

### 4.6 Shutdown

Spring calls `KinesisConsumerLifecycle.stop()`. KCL tells every processor (`shutdownRequested`), they write a final checkpoint, and the **leases are released** so that other instances can take over immediately instead of waiting for them to expire. Waits at most 30 seconds.

### 4.7 Several instances and shards (scaling)

- A shard is processed by **one instance at a time**. With 2 shards you can usefully run 2 instances, a third would sit idle.
- Instances that use the same `KINESIS_APPLICATION_NAME` form one consumer group: KCL spreads the leases between them automatically and rebalances when one joins or leaves.
- Order is guaranteed **per shard**, therefore per device (partition key). Not across devices.
- Section 7.12 shows this with two shards and two instances.

### 4.8 What is stored in MongoDB

Database `device_details_db`:

| Collection | One document is | `_id` | Indexes (created by Liquibase) |
|---|---|---|---|
| `device_events` | **one device** (its latest state) | `deviceId` | `idx_device_time` (deviceId, eventTimestamp desc), `idx_received_at` (receivedAt desc) |
| `failed_records` | one record that could not be processed | `shardId:sequenceNumber` | `idx_failed_at` (failedAt desc) |
| `DATABASECHANGELOG` | one applied Liquibase changeset | | written by Liquibase |
| `DATABASECHANGELOGLOCK` | the migration lock | | written by Liquibase |

`device_events` example (as stored in MongoDB):

```json
{
  "_id": "TAG-1001",
  "eventId": "5d1c3f6e-0a53-4c29-9b8e-2f0d2a0b7c11",
  "deviceId": "TAG-1001", "type": "GEOLOCATION",
  "latitude": 47.1415, "longitude": 9.5215, "batteryLevel": 87,
  "eventTimestamp": "2026-12-20T10:15:30Z",
  "receivedAt": "2026-12-20T10:15:31.204Z",
  "shardId": "shardId-000000000000",
  "sequenceNumber": "4966...",
  "created_at": "2026-12-20T10:15:31.210Z",
  "updated_at": "2026-12-20T10:15:31.210Z"
}
```

Every document in every collection of this service has `created_at` and `updated_at`.

**One document per device.** The first event of `TAG-1001` inserts the document. Every later event of `TAG-1001` updates it (position, battery, `eventId`, `eventTimestamp`, `updated_at`), `created_at` stays. 1,000 events of one device are still ONE document. The event history is not kept: if you need it, store events in a second collection with `_id = eventId`.

`failed_records` example:

```json
{
  "_id": "shardId-000000000000:4966...",
  "shardId": "shardId-000000000000", "sequenceNumber": "4966...",
  "rawPayload": "{\"this is\": not valid json",
  "reason": "com.fasterxml.jackson.core.JsonParseException: Unrecognized token 'not' ...",
  "failedAt": "2026-12-20T10:20:00Z",
  "created_at": "2026-12-20T10:20:00.012Z",
  "updated_at": "2026-12-20T10:20:00.012Z"
}
```

### 4.10 Audit timestamps: `created_at` and `updated_at`

Every document written by this service carries two timestamps (UTC, stored as MongoDB dates):

| Field | Set when | Changes later? |
|---|---|---|
| `created_at` | the document is inserted for the **first** time | **Never** |
| `updated_at` | **every** write: the insert and every later update | Yes, on every write |

What this looks like when a device sends two events (verified against a real MongoDB):

| | `created_at` | `updated_at` | content |
|---|---|---|---|
| 1st event (insert) | 13:52:36 | 13:52:36 | `batteryLevel = 90` |
| 2nd event, 4 s later (update) | 13:52:36 (unchanged) | 13:52:40 | `batteryLevel = 80` (new content) |

So `created_at` tells you when the service first saw the device, `updated_at` when it last changed, and a document where the two differ was updated at least once.

**How it is implemented (and why not the "obvious" way):**

- All writes go through `TimestampedMongoWriter`. It sends one MongoDB bulk upsert per document with two parts: `$set` for all fields **except** `created_at`, and `$setOnInsert` for `created_at`. MongoDB decides atomically whether the document is new, so two instances writing the same event at the same time cannot break it.
- Spring Data's `@CreatedDate` / `@LastModifiedDate` does not work here: our ids are assigned by us (`_id = deviceId`), so Spring cannot tell an insert from an update and never fills `created_at`.
- A plain `repository.save(...)` replaces the whole document and would **reset `created_at`** on every update. Do not use `save`/`saveAll` for writing. The repositories are for reading only.
- Both fields live in the base class `BaseDocument`, so a new document type gets them by writing `extends BaseDocument` and writing through the writer.
- In MongoDB the fields are `created_at` / `updated_at`. The REST API returns them like all other fields in camelCase: `createdAt`, `updatedAt`.
- Documents that were written **before** this feature existed have no timestamps. They get `updated_at` (and `created_at` stays missing, the upsert only sets it on insert) the next time they are written. If you need them filled, add a Liquibase changeset that does an `updateMany`.

### 4.11 Constants

All constants are in **one file**: `constants/AppConstants.java`, grouped by topic. No class contains these values as a magic text or number.

| Group | Contains | Example |
|---|---|---|
| `AppConstants.Config` | names of the settings blocks and switches used in annotations | `KINESIS_PREFIX = "demo.kinesis"` |
| `AppConstants.Mongo` | collection names, field names (`_id`, `created_at`, `updated_at`, ...), id format | `COLLECTION_DEVICE_EVENTS`, `FIELD_CREATED_AT` |
| `AppConstants.Api` | URL paths, parameter defaults, limits, JSON keys, answer messages | `BASE_PATH = "/api"`, `MAX_LIMIT = 200` |
| `AppConstants.Logging` | log context keys, header name, length limits | `MDC_SHARD_ID`, `HEADER_REQUEST_ID` |
| `AppConstants.Kinesis` | thread name, startup wait/retry values, shutdown timeout, LocalStack dummy credentials | `STREAM_CHECK_ATTEMPTS`, `SCHEDULER_THREAD_NAME` |

Use a constant with a static import of just that constant:

```java
import static com.sid.app.kinesis.constants.AppConstants.Mongo.FIELD_CREATED_AT;
```

**What does not belong in the constants file:** anything an operator may want to change without a new build (stream name, number of retries, endpoints, switches). Those are settings in `application.yml` / environment variables (section 10).

### 4.9 Concept → code map

| Kinesis / KCL concept | Where in this project |
|---|---|
| Stream, shard, partition key | `DeviceEventProducer.publish` (partition key = deviceId) |
| KCL Scheduler | `KinesisConsumerLifecycle` |
| Lease table (DynamoDB) | table named like `demo.kinesis.application-name` |
| One processor per shard | `DeviceEventRecordProcessorFactory` |
| Batch callback | `DeviceEventRecordProcessor.processRecords` |
| Checkpoint | `DeviceEventRecordProcessor.checkpoint` |
| Idempotent write, one document per device | `_id = deviceId` in `DeviceEventDocument`, upsert in `TimestampedMongoWriter` |
| Ignore outdated events | `TimestampedMongoWriter#upsertIfNewer` (match on `eventTimestamp <=`, duplicate key = outdated) |
| Dead letter | `failed_records`, `DeviceEventService.saveFailedRecord` |
| Polling vs Enhanced Fan-Out | `KINESIS_ENHANCED_FAN_OUT`, `KinesisConsumerLifecycle.buildRetrievalConfig` |

---

## 5. Project layout

```
spring-boot-aws-kinesis-mongo-service/
├── gradle.properties              ALL library, plugin and Java versions (change versions here)
├── .env                           Versions of the Docker images (read by docker compose)
├── build.gradle                   Build definition, no version numbers inside
├── settings.gradle                Plugin versions (from gradle.properties)
├── config/eclipse-formatter.xml   Code format rules used by Spotless at every build (plain, not Google style)
├── gradlew / gradlew.bat          Gradle wrapper (Gradle 8.14.3), no Gradle install needed
├── .editorconfig                  Code style: 4 spaces, UTF-8, LF, 120 columns
├── Dockerfile                     Builds the jar inside Docker and runs it
├── docker-compose.yml             LocalStack + MongoDB + mongo-express + the app
├── collection/
│   └── spring-boot-aws-kinesis-mongo-service.postman_collection.json   Postman: one folder, all 12 requests
├── scripts/
│   ├── check-vulnerabilities.ps1  Scans all libraries for known vulnerabilities (OSV)
│   └── accepted-risks.txt         Vulnerabilities that were reviewed and accepted, with the reason
├── src/test/java/                 114 unit tests (JUnit 6, Mockito, AssertJ) + testsupport/TestEvents
├── src/integrationTest/java/      39 integration tests (Testcontainers: real MongoDB + LocalStack)
└── src/main/
    ├── resources/
    │   ├── application.yml        All settings, each overridable by an environment variable
    │   ├── logback-spring.xml     Log format, console + rolling file
    │   └── db/changelog/          Liquibase: master changelog + changes/001-..., 002-...
    └── java/com/sid/app/kinesis/
        ├── KinesisDemoApplication.java        Entry point
        ├── constants/AppConstants.java        ALL constants of the application, grouped by topic
        ├── config/                            KinesisProperties, AwsClientsConfig, StartupLogger
        ├── migration/                         MigrationProperties, LiquibaseMongoMigration
        ├── consumer/                          KinesisConsumerLifecycle ◀ start here, RecordProcessorFactory, RecordProcessor ◀ and here
        ├── service/DeviceEventService.java    Parse, validate, save, retry, dead letter
        ├── model/                             DeviceEvent (JSON), BaseDocument (created_at/updated_at), DeviceEventDocument, FailedRecordDocument
        ├── repository/                        TimestampedMongoWriter (all writes), Spring Data repositories (reads)
        ├── producer/DeviceEventProducer.java  Test helper: puts events INTO the stream
        ├── controller/DeviceEventController.java  REST API
        ├── web/                               RequestLoggingFilter, GlobalExceptionHandler
        └── util/LogMasker.java                Hides passwords in logged URLs, shortens huge payloads
```

**Suggested reading order:** `application.yml` → `AwsClientsConfig` → `LiquibaseMongoMigration` → `KinesisConsumerLifecycle` → `DeviceEventRecordProcessor` → `DeviceEventService` → `DeviceEventDocument`. Every class has comments that explain the "why".

---

## 6. Build and run

### 6.1 Prerequisites

- **Docker** with Compose v2 (Docker Desktop or Rancher Desktop). **The Docker daemon must be running.**
- **JDK 21 or newer** to build and to run the app from the IDE (Option B). In IntelliJ set it as the Project SDK (File > Project Structure) and as the Gradle JVM (Settings > Build Tools > Gradle). The Gradle wrapper downloads Gradle itself.
- Free ports: `8080` (app), `4566` (LocalStack), `27018` (MongoDB), `8081` (mongo-express).

### 6.2 Option A: everything in Docker (simplest)

```powershell
cd D:\Git_Repo\Hilti\ONTrack_Documentation\docs\Int_Docs\Services\spring-boot-aws-kinesis-mongo-service
docker compose up --build
```

The first build downloads Gradle, the dependencies and the images and takes a few minutes. It is ready when you see:

```
... KinesisConsumerLifecycle : Kinesis stream 'demo-device-events' is ACTIVE
... KinesisConsumerLifecycle : KCL started: stream=demo-device-events leaseTable=kinesis-demo-consumer worker=... mode=polling
... DeviceEventRecordProcessor : Lease acquired, now processing shard shardId-000000000000 starting at ...
... StartupLogger : ==================== Application ready ====================
```

Stop with `Ctrl+C`. `docker compose down` removes the containers, `docker compose down -v` also deletes the MongoDB data and the LocalStack stream.

### 6.3 Option B: dependencies in Docker, app from your IDE (best for debugging)

```powershell
docker compose up -d mongo localstack mongo-express

$env:MONGODB_URI = "mongodb://localhost:27018/device_details_db"
.\gradlew.bat bootRun
```

`DEMO_AWS_ENDPOINT` already defaults to `http://localhost:4566`. In IntelliJ open the folder as a **Gradle** project, set `MONGODB_URI` in the run configuration, and run `KinesisDemoApplication`. You can then put breakpoints in `DeviceEventRecordProcessor.processRecords`.

### 6.4 Gradle commands

| Command | What it does |
|---|---|
| `.\gradlew.bat clean build` | Format the code, compile, run the unit tests, write the HTML report, build the jar `build/libs/spring-boot-aws-kinesis-mongo-service-1.0.0.jar`. The integration tests are part of it only when the switch `runIntegrationTests` is on (**currently OFF**, see [6.6](#66-tests-code-format-and-the-build)). |
| `.\gradlew.bat build -PrunIntegrationTests=true` | The same, with the integration tests (needs Docker running). |
| `.\gradlew.bat test` | Only the unit tests. |
| `.\gradlew.bat integrationTest` | Only the integration tests. |
| `.\gradlew.bat spotlessApply` | Only format the code. |
| `.\gradlew.bat bootJar` | Build only the executable jar (formats and compiles, runs no tests). |
| `.\gradlew.bat bootRun` | Run the app. |
| `.\gradlew.bat dependencies --configuration runtimeClasspath` | Show the full tree of libraries. |

### 6.5 Is it healthy?

```powershell
Invoke-RestMethod http://localhost:8080/actuator/health     # status = UP
Invoke-RestMethod http://localhost:8080/api/stats           # storedEvents = 0, failedRecords = 0
```

### 6.6 Tests, code format and the build

`.\gradlew.bat clean build` runs these steps, in this order. The build stops at the first step that fails:

| Step | Gradle task | What happens |
|---|---|---|
| 1. Format | `spotlessApply` | The Java, Gradle, YAML and XML files are formatted (see [section 14](#14-code-style)). |
| 2. Compile | `compileJava` | The application is compiled. |
| 3. Unit tests | `test` | 114 fast tests, nothing but Java and Mockito, no Docker. |
| 4. Integration tests | `integrationTest` | 39 tests against a real MongoDB and a real LocalStack, started in Docker by Testcontainers. **Only when the switch is on, currently it is OFF** (see below). |
| 5. Report | `testReport` | One HTML page with the results of step 3 and 4. It is written **even when a test fails**. |
| 6. Package | `bootJar` | The executable jar. |

Result: `BUILD SUCCESSFUL` only when the code is formatted and every test that ran passed.

**Switch the integration tests on and off.** They are switched **OFF** in the build for now (a build takes about 50 seconds instead of about 2 minutes 40 seconds and needs no Docker). The switch is one line in `gradle.properties`:

```properties
runIntegrationTests=false     # false = build runs only the unit tests   |   true = build runs the integration tests too
```

| What you want | How |
|---|---|
| Turn them on again for good | Change the line to `runIntegrationTests=true`. Nothing else. |
| Run them in ONE build only | `.\gradlew.bat build -PrunIntegrationTests=true` (the command line wins over the file). |
| Run only the integration tests, whatever the switch says | `.\gradlew.bat integrationTest` (the HTML report then contains them too). |

While the switch is off the build prints a reminder line `Integration tests are switched OFF ...`, and the report `build/reports/tests/all/index.html` shows the unit tests only. Nothing was deleted: the tests stay in `src/integrationTest/java` and are compiled when you run them.

**The test report.** Open this file in a browser after the build:

```
build/reports/tests/all/index.html            unit + integration tests together (open this one)
build/reports/tests/test/index.html           only the unit tests
build/reports/tests/integrationTest/index.html   only the integration tests
```

The console also prints one line per test and a summary per task, for example `:integrationTest: SUCCESS (39 tests, 39 passed, 0 failed, 0 skipped)`. Application logs of the tests are in `build/test-logs/`.

**Unit tests** (`src/test/java`) test one class each, all neighbours are mocks:

| Class under test | What the tests prove |
|---|---|
| `DeviceEventService` | One document per device. The newest event of a device wins inside a batch. Invalid JSON or a missing id goes to `failed_records`. Retries when MongoDB fails, and `false` (= no checkpoint) when it keeps failing. |
| `DeviceEventRecordProcessor` | The checkpoint is written only after a batch was stored. Every KCL exception (throttling, lease lost, invalid state) is handled. Shard end and shutdown write a final checkpoint. |
| `TimestampedMongoWriter` | The update has `$set` without `created_at` and `$setOnInsert` with it. The "only if newer" condition. A duplicate-key answer means "a newer state is stored" and is ignored, every other error is thrown. |
| `DeviceEventController` | Every endpoint: status codes (200, 202, 400, 404, 405, 500, 503), JSON, the `limit` is kept between 1 and 200, no internals in error answers. |
| `DeviceEventProducer`, `RequestLoggingFilter`, `GlobalExceptionHandler`, `LiquibaseMongoMigration`, `LogMasker`, `KinesisProperties`, the document classes | Defaults, partition key = deviceId, request id header and cleaned logging context, no secrets in messages or `toString`, `created_at` / `updated_at` rules. |

**Integration tests** (`src/integrationTest/java`) start the whole application:

| Test class | What it proves with the real infrastructure |
|---|---|
| `LiquibaseSchemaIT` | The collections and all indexes exist after startup, every changeset is recorded, running the migration again is harmless. |
| `TimestampedMongoWriterIT` | In real MongoDB: a new device is inserted, a newer event updates it (`created_at` kept, `updated_at` moves), an older event is ignored without an error, a batch with newer + older + new devices works. |
| `DeviceEventServiceIT` | Batches of raw Kinesis records end as the right documents, the same batch twice changes nothing, bad records land in `failed_records`. |
| `DeviceEventApiIT` | Every REST endpoint with filters, JSON and error handling on top of MongoDB, the health check, the `X-Request-Id` header. |
| `KinesisToMongoFlowIT` | **The whole flow** with nothing mocked: `POST /api/publish` -> Kinesis (LocalStack) -> KCL consumer -> MongoDB. A new device, an update, an outdated event that is ignored, an invalid record that is parked, and the REST API showing the result. The first record needs about a minute (KCL creates its lease table), so this class takes about two minutes. |

How the integration tests work:

- The Docker images are the ones of `.env` (`MONGO_IMAGE`, `LOCALSTACK_IMAGE`), so the tests run against the same versions as `docker compose`. They are pulled the first time. The containers are separate from the ones of `docker compose` (own ports, own data), so the tests never touch your `device_details_db`. They are removed when the tests end.
- These tests run when the switch above is on, or when you call `.\gradlew.bat integrationTest`. If Docker is not running, they are meant to be **skipped** (Testcontainers `disabledWithoutDocker`) and show up as skipped in the report. This was not tried here.
- Testcontainers 2.0.5 is used on purpose: the version Spring Boot ships (1.21.4) cannot talk to Docker Engine 29 (see `gradle.properties`).

**Handy commands**

```powershell
.\gradlew.bat test --tests "*DeviceEventServiceTest"                    # one test class
.\gradlew.bat integrationTest --tests "*TimestampedMongoWriterIT"       # one integration test class
.\gradlew.bat testReport                                                # rebuild the HTML report from the last results
.\gradlew.bat build -x spotlessApply                                    # build without formatting
```

**Adding a test.** Unit test: a class `XyzTest` in the same package under `src/test/java`. Integration test with MongoDB: a class `XyzIT extends MongoIntegrationTest` under `src/integrationTest/java`. Shared test data (`TestEvents`) is in `src/test/java/.../testsupport`.

---

## 7. Test it step by step

The commands are PowerShell. `curl.exe` versions are in 7.10, the Postman collection is in 7.11, how to read the messages in LocalStack is in 7.7.

### 7.1 Send one event and see it arrive in MongoDB

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/publish `
  -ContentType "application/json" `
  -Body '{"deviceId":"TAG-1001","type":"GEOLOCATION","latitude":47.1415,"longitude":9.5215,"batteryLevel":87}'
```

The answer shows the shard and sequence number Kinesis assigned. Wait one or two seconds (polling), then:

```powershell
Invoke-RestMethod http://localhost:8080/api/events
```

Your device is there with `receivedAt`, `shardId` and `sequenceNumber`. Run the POST again with another `batteryLevel`: the list still has ONE entry for `TAG-1001`, now with the new value (see [7.3](#73-one-document-per-device-a-new-event-updates-the-record)). In the log:

```
INFO  ... DeviceEventProducer       [shard=- req=...]  Published event eventId=... deviceId=TAG-1001 -> shard=shardId-000000000000 seq=...
INFO  ... DeviceEventRecordProcessor [shard=shardId-000000000000 req=-] Received 1 record(s) from shard shardId-000000000000 (behind latest by 0 ms)
INFO  ... DeviceEventService         [shard=shardId-000000000000 req=-] Stored the latest state of 1 device(s) from shard shardId-000000000000
```

**What you just proved:** Producer → Kinesis → KCL → processor → MongoDB.

### 7.2 Send a burst and watch batching

```powershell
1..20 | ForEach-Object {
  $body = @{ deviceId = "TAG-$(1000 + ($_ % 3))"; latitude = 47.0 + $_/100; longitude = 9.0 + $_/100; batteryLevel = 100 - $_ } | ConvertTo-Json
  Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/publish -ContentType "application/json" -Body $body | Out-Null
}
Invoke-RestMethod http://localhost:8080/api/stats
Invoke-RestMethod http://localhost:8080/api/devices/TAG-1001/events
```

20 events were sent, but `storedEvents` is **3**: the events belong to three devices (`TAG-1000`, `TAG-1001`, `TAG-1002`) and every device is ONE document that holds the values of its newest event. In the log, look at `Received N record(s)`: KCL delivers records in batches, not one by one. When one batch holds several events of the same device, the log says `N event(s) reduced to M device(s)` (DEBUG level).

### 7.3 One document per device: a new event updates the record

```powershell
$url = "http://localhost:8080/api/publish"
$first  = '{"deviceId":"TAG-2000","latitude":1.0,"longitude":2.0,"batteryLevel":90}'
$second = '{"deviceId":"TAG-2000","latitude":3.0,"longitude":4.0,"batteryLevel":80}'
Invoke-RestMethod -Method Post -Uri $url -ContentType "application/json" -Body $first | Out-Null
Start-Sleep -Seconds 3
Invoke-RestMethod -Method Post -Uri $url -ContentType "application/json" -Body $second | Out-Null
Start-Sleep -Seconds 3
Invoke-RestMethod http://localhost:8080/api/devices/TAG-2000/events
```

Two records went through Kinesis, but **only one document exists** (`_id = TAG-2000`). It shows the values of the second event (`batteryLevel` 80, latitude 3.0): the second event found the existing document and updated it.

**Old events do not overwrite newer ones.** Send an event for the same device with an OLDER `timestamp`:

```powershell
$old = '{"deviceId":"TAG-2000","batteryLevel":10,"timestamp":"2000-01-01T00:00:00Z"}'
Invoke-RestMethod -Method Post -Uri $url -ContentType "application/json" -Body $old | Out-Null
Start-Sleep -Seconds 3
Invoke-RestMethod http://localhost:8080/api/devices/TAG-2000/events      # still batteryLevel 80
```

The app log (with `APP_LOG_LEVEL=DEBUG`) says `Ignored 1 outdated event(s): a newer state is already stored`. This protects the stored state when Kinesis delivers an old record late, for example after a crash. Delivering the same event again is harmless: it updates the same document with the same content.

Look at the timestamps in the answer: `createdAt` is the moment the device was stored for the first time and stays, `updatedAt` is the moment of the last update. For a device with only one event the two values are equal.

### 7.4 Bad message: dead letter

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/publish/raw?partitionKey=bad" `
  -ContentType "text/plain" -Body '{"this is": not valid json'
Invoke-RestMethod http://localhost:8080/api/failed
```

The consumer keeps running and the payload appears in `failed_records` with the reason. The log shows a `WARN Invalid record skipped` line (payload shortened). Without this, one broken message could block the stream or vanish silently.

### 7.5 Messages sent while the consumer is down are not lost

1. Stop only the app: `docker compose stop app` (Option B: stop the IDE run).
2. `/api/publish` is not available while the app is down, so send straight to LocalStack. The `--data` value is the Base64 of `{"eventId":"offline-1","deviceId":"TAG-3000","latitude":47.2,"longitude":9.6,"batteryLevel":70}`:
   ```powershell
   docker exec demo-localstack awslocal kinesis put-record --stream-name demo-device-events --partition-key TAG-3000 --data BASE64_VALUE
   ```
   Create `BASE64_VALUE` with:
   ```powershell
   [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes('{"eventId":"offline-1","deviceId":"TAG-3000","latitude":47.2,"longitude":9.6,"batteryLevel":70}'))
   ```
3. Start the app again: `docker compose start app`.
4. `Invoke-RestMethod http://localhost:8080/api/devices/TAG-3000/events` shows `offline-1`. Kinesis kept the record and the consumer resumed from its checkpoint.

### 7.6 Checkpoint: a restart does not re-read old data

1. Note the position: look in the log for `Lease acquired, now processing shard ... starting at ...`.
2. `docker compose restart app`.
3. The new `Lease acquired` line shows a **sequence number** (the checkpoint) instead of the stream start. Old events are not processed again (`storedEvents` stays the same).

### 7.7 Look inside Kinesis (read the messages in LocalStack)

The REST API only shows what is already in MongoDB. To see the messages **while they are in the stream**, read them from LocalStack's Kinesis. `awslocal` is the AWS CLI that is built into the `demo-localstack` container, so nothing has to be installed.

```powershell
# 1. Does the stream exist?
docker exec demo-localstack awslocal kinesis list-streams

# 2. Read ALL messages of the shard from the oldest one (TRIM_HORIZON) and decode them
$it = docker exec demo-localstack awslocal kinesis get-shard-iterator --stream-name demo-device-events --shard-id shardId-000000000000 --shard-iterator-type TRIM_HORIZON --query ShardIterator --output text

docker exec demo-localstack awslocal kinesis get-records --shard-iterator $it --query "Records[].Data" --output text |
  ForEach-Object { $_ -split '\s+' } | Where-Object { $_ } |
  ForEach-Object { [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($_)) }
```

Kinesis returns every message as Base64, the last line turns it back into text. Output (one line per message):

```
{"eventId":"9d22ac4e-...","deviceId":"TAG-1001","type":"GEOLOCATION","latitude":57.1415,"longitude":10.5215,"batteryLevel":87,"timestamp":"2026-12-20T09:31:50.219Z"}
{"this is": not valid json
{"eventId":"postman-...","deviceId":"TAG-2000","type":"GEOLOCATION","latitude":1.0,"longitude":2.0,"batteryLevel":50,"timestamp":"..."}
```

You see every message that was sent, **including invalid ones** (the second line above ends up in `failed_records`, see [7.4](#74-bad-message-dead-letter)) and several events of the same device (MongoDB keeps only the newest per device).

| Question | Command |
|---|---|
| How many shards does the stream have, and their ids? | `docker exec demo-localstack awslocal kinesis describe-stream --stream-name demo-device-events` (look at `Shards[].ShardId`) |
| Read only messages sent from now on | same as above with `--shard-iterator-type LATEST`, then repeat `get-records` with the `NextShardIterator` from the answer |
| Read from a known position | `--shard-iterator-type AT_SEQUENCE_NUMBER --starting-sequence-number <seq>`. The sequence number is in the answer of `POST /api/publish` and in the log line `Published event ... seq=...` |
| How far has the app read? | see [7.8](#78-look-inside-dynamodb-leases-and-checkpoints), the `checkpoint` column |

Good to know:

- Reading does **not** remove anything. Kinesis keeps messages for its retention time (24 hours by default), so you can read the same messages again and again. The app's own progress is only the **checkpoint** in DynamoDB.
- A stream with several shards has one `--shard-id` per shard (`shardId-000000000000`, `shardId-000000000001`, ...). Messages of one device always land in the same shard because the partition key is the `deviceId`.
- The stream lives in LocalStack's memory. If the `demo-localstack` container is recreated (`docker compose down`), the stream and its messages are gone. The app creates the stream again at startup.
- `get-records` returns at most 10,000 records or 10 MB per call. For this demo that is more than enough.
### 7.8 Look inside DynamoDB (leases and checkpoints)

```powershell
docker exec demo-localstack awslocal dynamodb list-tables
docker exec demo-localstack awslocal dynamodb scan --table-name kinesis-demo-consumer
```

One row per shard: `leaseOwner` (the worker id from the log), `checkpoint` (last processed sequence number), `leaseCounter` (grows as the lease is renewed).

### 7.9 Look inside MongoDB

- **mongo-express:** http://localhost:8081 → `device_details_db` ([section 13](#13-mongo-express-browse-the-database)).
- **mongosh in the container:**
  ```powershell
  docker exec -it demo-mongo mongosh device_details_db --eval "db.device_events.find().sort({receivedAt:-1}).limit(5)"
  docker exec -it demo-mongo mongosh device_details_db --eval "db.device_events.getIndexes()"
  docker exec -it demo-mongo mongosh device_details_db --eval "db.DATABASECHANGELOG.find({}, {id:1, orderexecuted:1, exectype:1})"
  ```
- **MongoDB Compass:** connect to `mongodb://localhost:27018`.

### 7.10 The same calls with curl.exe

```powershell
curl.exe -X POST http://localhost:8080/api/publish -H "Content-Type: application/json" -d "{\"deviceId\":\"TAG-1001\",\"latitude\":47.1,\"longitude\":9.5,\"batteryLevel\":87}"
curl.exe http://localhost:8080/api/events
curl.exe http://localhost:8080/api/stats
```

### 7.11 Postman collection (all endpoints)

File: `collection/spring-boot-aws-kinesis-mongo-service.postman_collection.json`

1. In Postman choose **Import** and select the file.
2. You get one collection with **one folder, "Kinesis Mongo Service"**, that contains all 12 requests.
3. Collection variables (collection → **Variables** tab): `baseUrl` = `http://localhost:8080`, `deviceId` = `TAG-1001`, `limit` = `20`. No environment file is needed.
4. Run the requests in the given order, or run the whole folder with the **Collection Runner**. Every request has tests (status code and body checks).

| # | Request | Expected |
|---|---------|----------|
| 01 | Publish event | 202, shard and sequence number |
| 02 | Publish event for the update test device (run it twice, change `batteryLevel`) | 202 |
| 03 | Publish raw, invalid JSON | 202, record lands in dead letter |
| 04 | Publish event without deviceId | 400 `deviceId is required` |
| 05 | List devices (latest state) | 200, every entry has `createdAt` and `updatedAt` |
| 06 | State of one device | 200, at most one entry, for the device in `deviceId` |
| 07 | State of the update test device | 200, at most ONE entry for `TAG-2000` |
| 08 | Failed records | 200, list |
| 09 | Stats | 200, `storedEvents` and `failedRecords` |
| 10 | Health | 200, `UP` |
| 11 | Unknown URL | 404 |
| 12 | Wrong HTTP method | 405 |

Events reach MongoDB a moment after the publish request, so run 05 to 08 one or two seconds after 01 to 03. Publish requests (01 to 03) need the Kinesis consumer enabled (the normal Docker setup). With `KINESIS_ENABLED=false` they answer 503.

### 7.12 Optional: two shards and two instances (competing consumers)

1. Start fresh so the stream is recreated with 2 shards:
   ```powershell
   docker compose down -v
   $env:KINESIS_SHARD_COUNT = "2"
   docker compose up -d mongo localstack
   ```
2. Instance 1 (terminal 1):
   ```powershell
   $env:MONGODB_URI = "mongodb://localhost:27018/device_details_db"
   $env:KINESIS_SHARD_COUNT = "2"
   .\gradlew.bat bootRun
   ```
3. Instance 2 (terminal 2), different port:
   ```powershell
   $env:MONGODB_URI = "mongodb://localhost:27018/device_details_db"
   $env:SERVER_PORT = "8082"
   .\gradlew.bat bootRun
   ```
4. Wait about a minute, then scan the lease table (7.8). The two shards should have **different `leaseOwner` values**. Stop instance 1 and watch instance 2 take over its shard after the lease expires.

---

## 8. Versions and how to change them

**Every version of the build is in one of three files. No version number is written anywhere else.**

| File | What it controls |
|---|---|
| `gradle.properties` | Java release, Spring Boot, Gradle plugins, KCL, Liquibase, Lombok, and the **security overrides**. |
| `.env` | Docker image versions: Gradle build image, Java runtime image, LocalStack, MongoDB, mongo-express. Read automatically by `docker compose`. |
| `gradle/wrapper/gradle-wrapper.properties` | The Gradle version itself. Change with `.\gradlew.bat wrapper --gradle-version <x>`. |

Current main versions (`gradle.properties`):

| Property | Value | What it is |
|---|---|---|
| `javaRelease` | `21` | Bytecode level |
| `springBootVersion` | `4.2.1` | Spring Boot. Also decides Spring Framework 7.1, Tomcat 11, Jackson 3, Logback, the MongoDB driver, JUnit 6, Testcontainers 2 and everything not listed below. |
| `dependencyManagementPluginVersion` | `1.1.7` | Plugin that applies Spring Boot's version list |
| `kclVersion` | `3.6.0` | Kinesis Client Library |
| `liquibaseVersion` | `4.28.0` | Liquibase **core and** MongoDB extension (must always be equal) |
| `lombokVersion` | `1.18.48` | Lombok |
| `nettyVersion`, `snappyVersion`, `lz4Version`, `guavaVersion`, `orgJsonVersion` | see the file | **Overrides**, each with the reason or advisory it fixes. Spring Boot 4.2.1 already ships fixed Tomcat, Jackson, Commons Lang, HttpClient5, Log4j, OpenTelemetry and Testcontainers, so those overrides were removed. See [section 9](#9-security). |

**How to upgrade a version**

1. Change the number in `gradle.properties` (or `.env` for a Docker image).
2. `.\gradlew.bat clean build`
3. `.\scripts\check-vulnerabilities.ps1` (section 9).
4. Start the app and run a few steps of section 7.

Rules of thumb:
- Never raise Liquibase core without the extension (same number), and check that the jar still starts (`java -jar build/libs/*.jar`), see [troubleshooting](#16-troubleshooting).
- Keep **Netty on 4.1.x**: the AWS SDK's Netty client does not work with Netty 4.2.
- When Spring Boot is upgraded, delete the security overrides that Spring Boot now covers itself.
- Keep `JRE_IMAGE` in `.env` on the same major Java version as `javaRelease`.

---

## 9. Security

### 9.1 Checking dependency versions for known vulnerabilities

```powershell
.\scripts\check-vulnerabilities.ps1                 # every advisory counts
.\scripts\check-vulnerabilities.ps1 -FailOn HIGH    # only HIGH and CRITICAL fail the check
```

The script asks Gradle for **all libraries that are really on the runtime classpath** (about 190, including transitive ones such as Tomcat, Netty, Jackson, Kafka clients), and checks them against the free **OSV database** (https://osv.dev, needs internet). It lists every advisory with severity, CVE number and the fixed version. Exit code 0 means nothing is open, so it can run in CI. Advisories that were reviewed and accepted are listed in `scripts/accepted-risks.txt` with the reason and shown as `ACCEPTED`.

**Run it regularly.** New advisories appear every day, a clean result is only valid for the day it was made.

### 9.2 Result of the check (2026-12-20) and what was done

| | Spring Boot 3.3.5 (original) | Spring Boot 3.5.16 + overrides | Spring Boot 4.2.1 (now) |
|---|---|---|---|
| Libraries with known advisories | **30 of 163** | 3 of 173 | **1 of 187** |
| Worst findings | Tomcat 36 advisories (several critical, e.g. CVE-2025-24813 partial-PUT remote code execution), Spring Boot actuator bypass CVE-2026-22733, Netty 37 advisories across 5 modules incl. critical SNI bypass, Jackson 16, Apache Avro CVE-2024-47561 (critical), Logback 6, Kafka clients, Spring Data MongoDB SpEL injection | three Spring Framework 6.2 advisories (fix only in Spring Framework 7) and Wire | only Wire (accepted, below) |

What was changed over time:

1. **Spring Boot 3.3.5 → 3.5.16 → 4.2.1.** The first step removed most findings (Tomcat, Logback, Spring Data, Spring Boot, Avro, Kafka clients, commons-compress). The second step moved to Spring Framework 7.1, which contains the fixes for the three remaining Spring Framework 6.2 advisories, and it let us **delete** the Tomcat, Jackson, Commons Lang, HttpClient5/HttpCore5, Log4j, OpenTelemetry and Testcontainers overrides because Spring Boot 4.2.1 ships fixed versions itself.
2. **KCL 3.0.1 → 3.6.0** (current).
3. **Overrides that are still needed** (all in `gradle.properties`): Netty 4.1.137.Final (kept on the 4.1 line because the AWS SDK Netty client is not compatible with Netty 4.2, which Spring Boot 4 manages), snappy-java 1.1.10.9, lz4-java 1.11.4, Guava 33.7.2-jre, org.json 20260719.
4. Liquibase 4.28.0, Lombok 1.18.48 (no advisories). Liquibase is kept on 4.28.0 on purpose, see section 16.

**Open (accepted) findings: 1 advisory in 1 library** (`scripts/accepted-risks.txt`):

| Library | Advisory | Why it is accepted here |
|---|---|---|
| `wire-runtime-jvm` 5.2.0 | GHSA-7xpr-hc2w-34m9 | Comes with the Kinesis client for its optional AWS Glue schema registry. The service never decodes protobuf. The fix is a major upgrade (6.3.0) not tested with KCL. |

**Recommendation:** run the check again after every dependency change. Spring Boot 4.2 is the current line, check https://spring.io/projects/spring-boot#support for its support window.

### 9.3 Security of the application itself

This is a **local learning demo**. Do not expose it to a network as it is.

| Area | State | For anything beyond local use |
|---|---|---|
| REST API | **No authentication**, anybody who can reach port 8080 can publish and read | Add Spring Security (JWT/OAuth2) |
| MongoDB | No username/password in the Docker setup | Enable authentication, use a secret manager for the URI |
| mongo-express | **No login** (`ME_CONFIG_BASICAUTH=false`) and admin mode | Remove it, or enable basic auth, never publish its port |
| LocalStack | Accepts any credentials | Real IAM roles with least privilege |
| AWS keys | Read from environment variables or the AWS credential chain, never logged. `KinesisProperties.toString()` hides the secret key | Use IAM roles (no keys at all) |
| Logging | Passwords in URLs are masked, bad payloads are cut to 200 characters | Also make sure payloads contain no personal data |
| Errors | Callers get a short JSON message, stack traces only in the log | |
| Container | Runs as a non-root user | Add read-only filesystem, resource limits |
| Input | Request bodies are parsed as JSON, unknown fields ignored, `limit` is clamped to 1 to 200 | Add size limits and validation annotations |

---

## 10. Configuration reference

All settings are in `src/main/resources/application.yml` and can be overridden with environment variables.

| Environment variable | Default | Meaning |
|---|---|---|
| `KINESIS_ENABLED` | `true` | `false` starts only REST + MongoDB (no AWS needed). |
| `KINESIS_STREAM_NAME` | `demo-device-events` | Stream to consume and publish to. |
| `KINESIS_APPLICATION_NAME` | `kinesis-demo-consumer` | KCL application name = **DynamoDB lease table name**. Instances with the same name share the shards. |
| `AWS_REGION` | `eu-west-1` | Region of the clients. |
| `DEMO_AWS_ENDPOINT` | `http://localhost:4566` | LocalStack URL. **Set empty for real AWS.** |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | empty | Optional. Dummy values are used with LocalStack. With real AWS the standard credential chain is used. |
| `KINESIS_CREATE_STREAM` | `true` | Create the stream at startup if missing (local only). |
| `KINESIS_SHARD_COUNT` | `1` | Shards for the auto-created stream. |
| `KINESIS_INITIAL_POSITION` | `TRIM_HORIZON` | Where to start when no checkpoint exists: `TRIM_HORIZON` (oldest) or `LATEST`. |
| `KINESIS_ENHANCED_FAN_OUT` | `false` | `true` = Enhanced Fan-Out (real AWS only). |
| `KINESIS_METRICS_ENABLED` | `false` | Publish KCL metrics to CloudWatch. |
| `KINESIS_MAX_DB_RETRIES` | `3` | MongoDB write attempts per batch. |
| `MONGODB_URI` | `mongodb://localhost:27018/device_details_db` | MongoDB connection (also used by Liquibase, must contain the database name). Compose uses `mongodb://mongo:27017/device_details_db`. |
| `LIQUIBASE_ENABLED` | `true` | Apply the Liquibase changelog at startup. |
| `SERVER_PORT` | `8080` | Port of the REST API. |
| `APP_LOG_LEVEL` | `INFO` | Log level of our own code (`DEBUG` shows every parsed record). |
| `KCL_LOG_LEVEL` | `WARN` | Log level of the Kinesis Client Library. |
| `LOG_DIR` | `logs` (`/app/logs` in Docker) | Folder of the rolling log file `app.log`. |

**Pointing it at a real AWS stream**

```powershell
$env:DEMO_AWS_ENDPOINT = ""
$env:KINESIS_CREATE_STREAM = "false"
$env:KINESIS_STREAM_NAME = "<your-stream>"
$env:AWS_REGION = "eu-west-1"
$env:AWS_ACCESS_KEY_ID = "..."; $env:AWS_SECRET_ACCESS_KEY = "..."
$env:KINESIS_ENHANCED_FAN_OUT = "true"
```

The IAM user needs Kinesis read access, DynamoDB create/read/write on the `kinesis-demo-consumer` table, and CloudWatch `PutMetricData` if metrics are on. Use a **non-production** stream.

---

## 11. Logging

Every class that logs has Lombok's `@Slf4j`. Constructors come from `@RequiredArgsConstructor`, getters and builders from `@Getter` / `@Builder`.

**Line format** (`logback-spring.xml`):

```
2026-12-20 13:08:07.576 INFO  [http-nio-8080-exec-3] c.s.a.k.web.RequestLoggingFilter [shard=- req=3b40d9b8] GET /api/stats -> 200 (71 ms)
2026-12-20 13:10:12.104 INFO  [kcl-scheduler-1] c.s.a.k.c.DeviceEventRecordProcessor [shard=shardId-000000000000 req=-] Received 3 record(s) from shard shardId-000000000000 (behind latest by 0 ms)
```

| Part | Meaning |
|---|---|
| `shard=...` | Set while a Kinesis batch is processed. Search the log for it to follow one shard. |
| `req=...` | Set for every HTTP request, also returned in the `X-Request-Id` header. Finds all lines of one API call. |
| `-` | Not set for this thread. |

| Level | What |
|---|---|
| `INFO` | Milestones: startup configuration, Liquibase result, KCL started/stopped, lease acquired, batch received, events stored, every HTTP request, published events. |
| `WARN` | Recovered or caller-caused things: invalid record skipped, MongoDB write retry, checkpoint skipped, lease lost, rejected HTTP requests (404, 405, 400). One short line, no stack trace. |
| `ERROR` | Real problems with the stack trace: MongoDB write given up, batch not stored, Liquibase failed, unexpected exception in a request. |
| `DEBUG` | Detail: every parsed record, checkpoint saved, which AWS credentials are used. Switch on with `APP_LOG_LEVEL=DEBUG`. |

**Where:** the console (`docker compose logs -f app`) and a rolling file `logs/app.log` (10 MB per file, 7 days, 200 MB total). With Docker Compose the folder `./logs` on your machine is mounted into the container.

**Safe logging:** passwords in connection URLs are masked (`mongodb://***@host`), the secret key is never printed, bad payloads are cut to 200 characters (`LogMasker`).

---

## 12. Liquibase (MongoDB schema)

Liquibase applies versioned schema changes to MongoDB, like it does for SQL databases. The changelog is in `src/main/resources/db/changelog/`:

| File | What it does |
|---|---|
| `db.changelog-master.xml` | List of all change files, in order. |
| `changes/001-create-device-events.xml` | Collection `device_events` and indexes `idx_device_time`, `idx_received_at`. |
| `changes/002-create-failed-records.xml` | Collection `failed_records` and index `idx_failed_at`. |

How it works:

1. At startup `LiquibaseMongoMigration` runs the changelog, **before** the Kinesis consumer starts. If it fails, the service does not start.
2. Every applied changeset is recorded in the MongoDB collection **`DATABASECHANGELOG`** (id, author, file, time, checksum). A changeset runs once per database, so restarting is safe.
3. **`DATABASECHANGELOGLOCK`** stops two instances from migrating at the same time.
4. Spring Data's own index creation is off (`auto-index-creation: false`), so there is exactly one owner of the schema.
5. Changesets that create a collection have a precondition (`collectionExists`, `onFail=MARK_RAN`): if the collection already exists, Liquibase marks the changeset as done instead of failing.

**To change the schema:** never edit a changeset that was already applied (its checksum is stored). Add a new file, for example `changes/003-add-index-type.xml`, and list it in the master changelog.

Liquibase has no built-in MongoDB support. The project uses the `liquibase-mongodb` extension. Core and extension must have the same version (`liquibaseVersion`), and the extension's `liquibase-commercial` dependency is excluded in `build.gradle` because it clashes with the core. Turn it off with `LIQUIBASE_ENABLED=false` (MongoDB then creates the collections lazily on the first write, without indexes).

---

## 13. mongo-express (browse the database)

`docker-compose.yml` starts **mongo-express**, a web UI for MongoDB, next to the database.

1. `docker compose up -d mongo mongo-express` (or the full stack).
2. Open **http://localhost:8081**. No login.
3. Click the database **`device_details_db`**. You will see:

| Collection | Content |
|---|---|
| `device_events` | One document per device (latest state). Open one to see `_id` (= deviceId), `eventId`, `shardId`, `sequenceNumber`, `receivedAt`. |
| `failed_records` | Messages that could not be parsed, with `rawPayload` and `reason`. |
| `DATABASECHANGELOG` | One document per applied Liquibase changeset. |
| `DATABASECHANGELOGLOCK` | The migration lock. |

4. Inside a collection use the search box, for example `{ "deviceId": "TAG-1001" }`, and the **Indexes** section to see the indexes Liquibase created.

If `device_details_db` is not in the list yet, nothing has been written to the Docker MongoDB. Start the app against it and refresh. mongo-express always shows the MongoDB **inside Docker** (host port 27018). If you set `MONGODB_URI` to another MongoDB (for example one installed on your machine, port 27017), look at that one with MongoDB Compass.

---

## 14. Code style

Plain standard Java formatting: **4 spaces** indentation, 120 columns, LF line endings, no wildcard imports. It does **not** use Google Java Format.

**The code is formatted automatically at the start of every build** (`spotlessApply` runs before `compileJava`), so what is compiled and tested is always the formatted code.

- The rules are in `config/eclipse-formatter.xml` (the Eclipse formatter engine through the Spotless plugin). It breaks lines that are longer than 120 columns and fixes indentation. It never joins lines you wrapped yourself and it does not touch comments or Javadoc, so tables and `<pre>` blocks in Javadoc stay as written.
- Imports: static imports first, then `java.*`, then everything else, alphabetical inside every group. Trailing spaces are removed and every file ends with a newline.
- Format without building: `.\gradlew.bat spotlessApply`. Build without formatting: `.\gradlew.bat build -x spotlessApply`. The Docker build does not format (`-PskipFormat`).
- `.editorconfig` has the same basics (4 spaces, UTF-8, LF, 120 columns), so IntelliJ and VS Code format while you type in the same way.

Comments explain the "why" and the flow: every class has a header describing its role, every endpoint documents URL, parameters and an example, and non-obvious lines (checkpoint order, partition key, idempotent `_id`, version pins) have a short comment.

---

## 15. What this demo simplifies compared with production

| Topic | Demo | Typical production setup |
|---|---|---|
| Checkpoint frequency | After every batch | Every 15 s (fewer DynamoDB writes, more replays after a crash) |
| Failed MongoDB write | Retry 3×, then skip the checkpoint and log | Logged and counted, batch continues |
| Message routing | One processor | Strategy → filters → processors per device type |
| Mongo writes | `saveAll` | Bulk upserts and geospatial updates |
| Read mode | Polling | Enhanced Fan-Out |
| Metrics | Logs only | Micrometer counters + KCL CloudWatch metrics |
| Stream creation | Done by the app | Done by infrastructure |
| Security | None | JWT, tenant isolation, IAM roles |

**Known limitation:** if a batch fails to save and a *later* batch succeeds, the later checkpoint also covers the failed one. A production service must alert, stop the shard or push the batch to a retry queue in that case.

---

## 16. Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| IntelliJ shows red code such as *"Field 'service' might not have been initialized"* or *cannot find symbol log / getId()*, but Gradle builds fine | **Lombok is not active in the IDE.** (1) Settings → Plugins: the **Lombok** plugin must be enabled. (2) Settings → Build, Execution, Deployment → Compiler → Annotation Processors → **Enable annotation processing**. (3) Gradle tool window → **Reload All Gradle Projects**. (4) If the project was imported as Maven earlier, unlink it (Maven tool window → right-click → Unlink Maven Projects; remove `pom.xml` leftovers in `.idea`). (5) File → Invalidate Caches → Invalidate and Restart. |
| `failed to connect to the docker API` | Docker daemon is not running. Start Docker/Rancher Desktop. |
| App log repeats `Kinesis is not ready yet ... Connection refused` | LocalStack is not up or not reachable. Check `docker compose ps` and http://localhost:4566/_localstack/health. The app retries 10 times (30 s). |
| `MongoTimeoutException` / cannot connect | Wrong `MONGODB_URI`. From the host the Docker MongoDB is on **27018**, inside Compose it is `mongo:27017`. |
| App stops with `Liquibase migration failed` | Read the `ERROR` line above it. Usual causes: MongoDB not reachable, or `MONGODB_URI` has no database name (`mongodb://host:27017/device_details_db`). |
| Jar fails with `nestedEntryName must not be empty` or `Could not initialize class com.datical...` / `NoSuchMethodError ... ValueHandlerUtil` | Liquibase version problem. The extension must have the same version as core, the `liquibase-commercial` exclude must stay, and newer extension versions fail inside a packaged jar: 4.33.0 with exactly this error, 4.31.1 also failed to start from the jar. `4.28.0` (no known vulnerabilities) is the tested version. After changing `liquibaseVersion` always run `java -jar build\libs\*.jar`, not only `bootRun`. |
| Events published but `storedEvents` stays 0 | Look for `Received ...` lines in the log. None: KCL has not taken a lease yet (wait a few seconds), or `KINESIS_INITIAL_POSITION=LATEST` and the events were sent before startup. |
| Old events not re-read after a restart | Expected, a checkpoint exists. To start over: `docker compose down -v`. |
| `UnknownHostException: localstack` when running from the IDE | You use the Compose host name outside Docker. Use `DEMO_AWS_ENDPOINT=http://localhost:4566`. |
| mongo-express shows no `device_details_db` | Nothing has been written to the Docker MongoDB yet. Run the app with `MONGODB_URI=mongodb://localhost:27018/device_details_db`, then refresh. |
| Several documents for the same device (random UUIDs as _id) | They were written by an older version of this demo that stored one document per event. The current version uses _id = deviceId and never touches them. Delete them once: in mongo-express open device_events and use **Delete all documents**, or docker exec demo-mongo mongosh device_details_db --eval "db.device_events.deleteMany({})". New events recreate one document per device. |
| No `logs/app.log` | The log folder is not writable. Set `LOG_DIR` to a folder you can write to. The console log always works. |
| Port already in use | Change the host side of the port mapping in `docker-compose.yml`, or `SERVER_PORT` for the app. |
| Gradle: `Remote host terminated the handshake` / `TLS protocol versions` | Network or proxy drops the HTTPS connection to Maven Central or the Gradle plugin portal. It is often intermittent: run the same command again, Gradle keeps what it already downloaded. Otherwise set the proxy in `%USERPROFILE%\.gradle\gradle.properties` (`systemProp.https.proxyHost`, `systemProp.https.proxyPort`) and, if your company re-signs HTTPS traffic, import its root certificate into the JDK that runs Gradle. |
| Gradle / IntelliJ: `error: release version 21 not supported` | Gradle runs on an older JDK. Use JDK 21 or newer: set `JAVA_HOME` for the command line, and in IntelliJ the Project SDK and the Gradle JVM (Settings > Build Tools > Gradle). |
| `java -jar` fails with `UnsupportedClassVersionError ... class file version 65.0` | The `java` on your PATH is older than 21 (for example 17). Run the jar with JDK 21, for example `& "C:\Program Files\OpenLogic\jdk-21.0.12.8-hotspot\bin\java.exe" -jar build\libs\spring-boot-aws-kinesis-mongo-service-1.0.0.jar`, or put JDK 21 first on PATH. In IntelliJ set **Project SDK** and **Gradle JVM** to 21. |
| Want more KCL detail | `KCL_LOG_LEVEL=INFO` (or `DEBUG`). |

---

## 17. Verification status

**Build and tests (2026-12-20, Spring Boot 4.2.1, Java 21):** with the integration tests switched on, `.\gradlew.bat clean build` ended with `BUILD SUCCESSFUL` (about 2 min 40 s): format, compile, **114 of 114 unit tests** and **39 of 39 integration tests** passed (MongoDB and LocalStack in Docker, including the full Kinesis -> consumer -> MongoDB flow), the combined HTML report `build/reports/tests/all/index.html` was written. A failing test also writes the report (tried with a test run that matches no test). The Docker image build of the `app` container was changed to skip formatting; that build was checked as a plain Gradle build without `.env` and `config/`, the `docker compose build` itself was not repeated afterwards.

**Tested** (Windows, Gradle 8.14.3 wrapper, JDK 21 running Gradle, Java 21 bytecode, MongoDB on `localhost:27017`):

- `.\gradlew.bat clean bootJar` builds with the versions in `gradle.properties`.
- `scripts\check-vulnerabilities.ps1` (OSV, 187 libraries) reports 0 open and 1 accepted advisory (exit code 0), see section 9.2.
- The **packaged jar** (`java -jar build\libs\...jar` on JDK 21.0.12, against the Docker MongoDB and LocalStack, throw-away database and stream) starts, Liquibase creates the collections and indexes from inside the jar, a published event reaches MongoDB, a newer event updates the device document, an older one is ignored, an invalid record lands in `failed_records`, and the log has 0 ERROR lines. In an earlier run with `KINESIS_ENABLED=false` the endpoints answered as documented: `/actuator/health` 200, `/api/stats` 200, `/api/events` 200, `/api/failed` 200, unknown URL 404, wrong method 405, invalid JSON 400, publish 503 while Kinesis is off. The log has no stack traces for these.
- **One document per device** was verified end to end (LocalStack Kinesis + Docker MongoDB, throw-away database, since removed): a second event of the same device updated the existing document (`created_at` unchanged, `updated_at` moved, new content), an older event was ignored, the same event delivered again created no duplicate, three events of one device in one batch ended as one document with the newest content. Nothing landed in `failed_records`.
- **Audit timestamps** were verified against a real MongoDB with a throw-away test (since removed): `created_at` unchanged and `updated_at` moved on update. Same result for `failed_records`. See [4.10](#410-audit-timestamps-created_at-and-updated_at).
- With `KINESIS_ENABLED=true` and no LocalStack the app creates all beans and retries the connection as designed (tested with an earlier build of the same code).

**Not tested:** the Docker image build of the `app` container (`docker compose build app` with the Java 21 base images `gradle:8.14.3-jdk21` and `eclipse-temurin:21-jre`). Section 7 is the checklist to do that on your machine. If a step behaves differently, compare with the log lines quoted in this README.

Note: the test runs also created the Liquibase collections and indexes in the database `device_details_db` of the MongoDB on port 27017 of that machine.
