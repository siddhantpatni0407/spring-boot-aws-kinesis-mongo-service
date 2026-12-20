package com.sid.app.kinesis.constants;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

/**
 * All constants of the application in ONE place, grouped by topic. Nothing in the code should contain these
 * values as a "magic" text or number.
 *
 * <p>Use them with a static import of the single constant you need, for example
 * {@code import static com.sid.app.kinesis.constants.AppConstants.Mongo.FIELD_CREATED_AT;}.
 *
 * <p>What does NOT belong here: values an operator may want to change without a new build (stream name, retry count,
 * endpoints, ...). Those are settings in {@code application.yml} and can be set with environment variables.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class AppConstants {

    /** Names of the settings blocks in application.yml, used in {@code @ConfigurationProperties}/{@code @ConditionalOnProperty}. */
    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    public static final class Config {
        public static final String KINESIS_PREFIX = "demo.kinesis";
        public static final String LIQUIBASE_PREFIX = "demo.liquibase";
        /** Name of the on/off switch inside a settings block, for example demo.kinesis.enabled. */
        public static final String ENABLED = "enabled";
        public static final String TRUE = "true";
        /** Matches the {@code "enabled"} switch by default when the setting is missing (Liquibase is on unless switched off). */
        public static final boolean DEFAULT_ENABLED = true;
    }

    /** MongoDB: collection names, field names and document id rules. */
    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    public static final class Mongo {
        public static final String COLLECTION_DEVICE_EVENTS = "device_events";
        public static final String COLLECTION_FAILED_RECORDS = "failed_records";

        /** MongoDB's primary key field. */
        public static final String FIELD_ID = "_id";

        /**
         * Set ONCE when the document is first inserted and never changed afterwards. Written by
         * {@code TimestampedMongoWriter}.
         */
        public static final String FIELD_CREATED_AT = "created_at";

        /** Set on EVERY write (insert and every later update). Written by {@code TimestampedMongoWriter}. */
        public static final String FIELD_UPDATED_AT = "updated_at";

        /** Field the "newest events first" query sorts by. Backed by index idx_received_at (see Liquibase). */
        public static final String FIELD_RECEIVED_AT = "receivedAt";

        /** Time the device reports for an event. Decides which event is newer when a device document is updated. */
        public static final String FIELD_EVENT_TIMESTAMP = "eventTimestamp";

        /** MongoDB error code "duplicate key". Expected when an outdated event meets a newer stored state. */
        public static final int DUPLICATE_KEY_ERROR_CODE = 11000;

        /** Joins shard id and sequence number into the id of a failed record: shardId-000000000000:4966... */
        public static final String FAILED_RECORD_ID_SEPARATOR = ":";
    }

    /** REST API: paths, parameters, limits and the keys of the JSON answers. */
    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    public static final class Api {
        public static final String BASE_PATH = "/api";
        public static final String PATH_PUBLISH = "/publish";
        public static final String PATH_PUBLISH_RAW = "/publish/raw";
        public static final String PATH_EVENTS = "/events";
        public static final String PATH_DEVICE_EVENTS = "/devices/{deviceId}/events";
        public static final String PATH_FAILED = "/failed";
        public static final String PATH_STATS = "/stats";

        /** Spring Boot actuator (health). Logged at DEBUG only so health checks do not flood the log. */
        public static final String ACTUATOR_PREFIX = "/actuator";

        /** The default is a String because annotation values must be compile-time constants. */
        public static final String DEFAULT_LIMIT = "20";
        public static final int MIN_LIMIT = 1;
        public static final int MAX_LIMIT = 200;
        public static final String DEFAULT_RAW_PARTITION_KEY = "raw-key";

        public static final String JSON_ERROR = "error";
        public static final String JSON_MESSAGE = "message";
        public static final String JSON_SHARD_ID = "shardId";
        public static final String JSON_SEQUENCE_NUMBER = "sequenceNumber";
        public static final String JSON_STORED_EVENTS = "storedEvents";
        public static final String JSON_FAILED_RECORDS = "failedRecords";

        public static final String MSG_PUBLISHED = "Sent to Kinesis. The consumer will store it in MongoDB shortly.";
        public static final String MSG_DEVICE_ID_REQUIRED = "deviceId is required";
        public static final String MSG_KINESIS_DISABLED = "Kinesis is disabled (KINESIS_ENABLED=false)";
        public static final String MSG_BAD_BODY = "Request body is not valid JSON for this endpoint";
        public static final String MSG_INTERNAL_ERROR = "Internal error, see the service log for details";
    }

    /** Logging: context keys (MDC), headers and limits that protect the log. */
    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    public static final class Logging {
        /** MDC key printed as shard=... in every log line written while a Kinesis shard is processed. */
        public static final String MDC_SHARD_ID = "shardId";

        /** MDC key printed as req=... in every log line written while an HTTP request is handled. */
        public static final String MDC_REQUEST_ID = "requestId";

        public static final String HEADER_REQUEST_ID = "X-Request-Id";
        public static final int REQUEST_ID_LENGTH = 8;

        /** A bad payload is cut to this length in the log so one broken record cannot flood it. */
        public static final int MAX_PAYLOAD_LENGTH = 200;

        /** Replaces "user:password@" in connection URLs before they are logged. */
        public static final String MASKED_CREDENTIALS = "***@";
    }

    /** Kinesis, KCL and AWS. */
    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    public static final class Kinesis {
        /** Used when the published event has no type. */
        public static final String DEFAULT_EVENT_TYPE = "GEOLOCATION";

        /** Name of the thread that runs the KCL Scheduler (visible in thread dumps and logs). */
        public static final String SCHEDULER_THREAD_NAME = "kcl-scheduler";

        /** At startup: how often to check that the stream exists, and how long to wait between two checks. */
        public static final int STREAM_CHECK_ATTEMPTS = 10;
        public static final long STREAM_CHECK_PAUSE_MS = 3000;

        /** After creating the stream: how often to check (once per second) that it became ACTIVE. */
        public static final int STREAM_ACTIVE_ATTEMPTS = 30;
        public static final long STREAM_ACTIVE_PAUSE_MS = 1000;

        /** At shutdown: how long KCL may take to checkpoint and release the leases. */
        public static final long GRACEFUL_SHUTDOWN_SECONDS = 30;

        /** The pause before MongoDB write attempt n+1 is DB_RETRY_PAUSE_MS multiplied by n. */
        public static final long DB_RETRY_PAUSE_MS = 500;

        public static final String UNKNOWN_HOST = "unknown-host";

        /** LocalStack speaks plain JSON, the AWS SDK would use CBOR by default. This system property switches it off. */
        public static final String SYSTEM_PROPERTY_CBOR = "aws.cborEnabled";
        public static final String SYSTEM_PROPERTY_CBOR_OFF = "false";

        /** LocalStack accepts any credentials, but the SDK insists on having some. */
        public static final String LOCAL_DUMMY_ACCESS_KEY = "test";
        public static final String LOCAL_DUMMY_SECRET_KEY = "test";
    }
}
