package com.sid.app.kinesis.service;

import static com.sid.app.kinesis.constants.AppConstants.Kinesis.DB_RETRY_PAUSE_MS;
import static com.sid.app.kinesis.constants.AppConstants.Mongo.FIELD_EVENT_TIMESTAMP;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.sid.app.kinesis.config.KinesisProperties;
import com.sid.app.kinesis.model.DeviceEvent;
import com.sid.app.kinesis.model.DeviceEventDocument;
import com.sid.app.kinesis.model.FailedRecordDocument;
import com.sid.app.kinesis.repository.TimestampedMongoWriter;
import com.sid.app.kinesis.util.LogMasker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import software.amazon.kinesis.retrieval.KinesisClientRecord;
import tools.jackson.databind.ObjectMapper;

/**
 * The business logic of the demo: turn a batch of raw Kinesis records into MongoDB documents.
 *
 * <p>This class knows nothing about KCL lifecycle or checkpoints. It only answers the question
 * "was this whole batch stored?". The caller ({@code DeviceEventRecordProcessor}) uses the answer to
 * decide whether it is safe to checkpoint.
 *
 * <p>There is ONE document per device ({@code _id} = deviceId). A new event of a known device UPDATES that document,
 * an event of an unknown device INSERTS it. All writes go through {@link TimestampedMongoWriter}, which sets
 * {@code created_at} (first insert only) and {@code updated_at} (every write) on every document.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DeviceEventService {

    private final ObjectMapper objectMapper;
    private final TimestampedMongoWriter mongoWriter;
    private final KinesisProperties props;

    /**
     * Parses and stores one batch of records from one shard.
     *
     * @return true when every valid record of the batch is now in MongoDB (it is then safe to
     *         checkpoint), false when MongoDB kept failing after all retries
     */
    public boolean processBatch(String shardId, List<KinesisClientRecord> records) {
        log.debug("Processing batch of {} record(s) from shard {}", records.size(), shardId);
        List<DeviceEventDocument> documents = new ArrayList<>();
        int invalid = 0;

        for (KinesisClientRecord record : records) {
            String payload = toUtf8(record);
            try {
                // Step 1: JSON text -> DeviceEvent
                DeviceEvent event = objectMapper.readValue(payload, DeviceEvent.class);
                validate(event);
                log.debug("Parsed event eventId={} deviceId={} seq={}",
                        event.eventId(), event.deviceId(), record.sequenceNumber());

                // Step 2: DeviceEvent -> Mongo document (remember where it came from)
                documents.add(DeviceEventDocument.from(event, shardId, record.sequenceNumber()));
            } catch (Exception e) {
                // A "poison pill": retrying will never fix invalid JSON, so park it and move on.
                invalid++;
                log.warn("Invalid record skipped: shard={} seq={} reason={} payload={}",
                        shardId, record.sequenceNumber(), e.getMessage(), LogMasker.truncate(payload));
                saveFailedRecord(shardId, record, payload, e);
            }
        }

        if (documents.isEmpty()) {
            log.info("Batch from shard {} had nothing to store (invalid={})", shardId, invalid);
            return true;
        }
        // Several events of the same device in one batch: only the newest one matters for the stored state.
        Collection<DeviceEventDocument> latestPerDevice = latestPerDevice(documents);
        if (latestPerDevice.size() < documents.size()) {
            log.debug("Batch from shard {}: {} event(s) reduced to {} device(s)",
                    shardId, documents.size(), latestPerDevice.size());
        }
        boolean stored = saveWithRetry(shardId, latestPerDevice);
        if (stored && invalid > 0) {
            log.warn("Batch from shard {} stored {} device(s), {} invalid record(s) went to failed_records",
                    shardId, latestPerDevice.size(), invalid);
        }
        return stored;
    }

    /**
     * Keeps only the newest event (by event timestamp) of every device. On a tie the LATER record of the batch wins,
     * because Kinesis keeps the order of one device (same partition key = same shard).
     */
    private Collection<DeviceEventDocument> latestPerDevice(List<DeviceEventDocument> documents) {
        Map<String, DeviceEventDocument> newest = new LinkedHashMap<>();
        for (DeviceEventDocument document : documents) {
            newest.merge(document.getId(), document,
                    (current, candidate) -> candidate.getEventTimestamp().isBefore(current.getEventTimestamp())
                            ? current
                            : candidate);
        }
        return newest.values();
    }

    /** Stores the documents; transient MongoDB problems are retried with a growing pause. */
    private boolean saveWithRetry(String shardId, Collection<DeviceEventDocument> documents) {
        for (int attempt = 1; attempt <= props.maxDbRetries(); attempt++) {
            try {
                // One upsert per device (_id = deviceId): an existing device is UPDATED, a new one is INSERTED.
                // An event older than the stored state is ignored. The writer also sets created_at / updated_at.
                mongoWriter.upsertIfNewer(documents, DeviceEventDocument.class, FIELD_EVENT_TIMESTAMP);
                log.info("Stored the latest state of {} device(s) from shard {}", documents.size(), shardId);
                return true;
            } catch (RuntimeException e) {
                boolean lastAttempt = attempt == props.maxDbRetries();
                if (lastAttempt) {
                    log.error("MongoDB write failed, giving up after {} attempt(s): shard={} events={}",
                            attempt, shardId, documents.size(), e);
                } else {
                    log.warn("MongoDB write failed (attempt {}/{}), retrying: shard={} reason={}",
                            attempt, props.maxDbRetries(), shardId, e.getMessage());
                    sleep(DB_RETRY_PAUSE_MS * attempt);
                }
            }
        }
        return false;
    }

    private void validate(DeviceEvent event) {
        if (event.eventId() == null || event.eventId().isBlank()) {
            throw new IllegalArgumentException("eventId is required");
        }
        if (event.deviceId() == null || event.deviceId().isBlank()) {
            throw new IllegalArgumentException("deviceId is required");
        }
    }

    private void saveFailedRecord(String shardId, KinesisClientRecord record, String payload, Exception cause) {
        try {
            mongoWriter.upsert(
                    new FailedRecordDocument(shardId, record.sequenceNumber(), payload, cause.toString()),
                    FailedRecordDocument.class);
            log.debug("Stored failed record shard={} seq={}", shardId, record.sequenceNumber());
        } catch (RuntimeException e) {
            // Never let the dead-letter store break the main flow.
            log.error("Could not store failed record: shard={} seq={}", shardId, record.sequenceNumber(), e);
        }
    }

    /** Record payload is a ByteBuffer; duplicate() so we do not move the original read position. */
    private String toUtf8(KinesisClientRecord record) {
        return StandardCharsets.UTF_8.decode(record.data().duplicate()).toString();
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting to retry the MongoDB write");
        }
    }
}
