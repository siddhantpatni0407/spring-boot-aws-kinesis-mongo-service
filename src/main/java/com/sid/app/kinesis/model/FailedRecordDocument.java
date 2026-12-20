package com.sid.app.kinesis.model;

import static com.sid.app.kinesis.constants.AppConstants.Mongo.COLLECTION_FAILED_RECORDS;
import static com.sid.app.kinesis.constants.AppConstants.Mongo.FAILED_RECORD_ID_SEPARATOR;

import java.time.Instant;

import lombok.Getter;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

/**
 * A record we could not process (for example invalid JSON). Stored in collection {@code failed_records}
 * so nothing disappears silently. It is a very small "dead letter" store: you can look at the raw
 * payload and the reason, fix the producer, and re-publish if needed.
 *
 * <p>{@code created_at} / {@code updated_at} come from {@link BaseDocument}. If the same bad record is delivered
 * again, {@code created_at} stays and {@code updated_at} moves, so you can see it was seen more than once.
 */
@Getter
@NoArgsConstructor
@Document(collection = COLLECTION_FAILED_RECORDS)
public class FailedRecordDocument extends BaseDocument {

    @Id
    private String id;

    private String shardId;
    private String sequenceNumber;
    private String rawPayload;
    private String reason;
    private Instant failedAt;

    public FailedRecordDocument(String shardId, String sequenceNumber, String rawPayload, String reason) {
        // shardId + sequenceNumber uniquely identify a Kinesis record, so a replay overwrites itself.
        this.id = shardId + FAILED_RECORD_ID_SEPARATOR + sequenceNumber;
        this.shardId = shardId;
        this.sequenceNumber = sequenceNumber;
        this.rawPayload = rawPayload;
        this.reason = reason;
        this.failedAt = Instant.now();
    }
}
