package com.sid.app.kinesis.model;

import static com.sid.app.kinesis.constants.AppConstants.Mongo.COLLECTION_DEVICE_EVENTS;

import java.time.Instant;

import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

/**
 * How the latest state of ONE device is stored in MongoDB (collection {@code device_events}).
 *
 * <p><b>One document per device.</b> {@code _id} is the {@code deviceId}. When a new event of a device arrives, the
 * existing document of that device is UPDATED (position, battery, timestamps, ...) instead of a new document being
 * inserted. So 1,000 events of {@code TAG-1001} result in ONE document that always shows the newest state.
 *
 * <p><b>Why {@code _id} = {@code deviceId}?</b> MongoDB guarantees one document per {@code _id}, so "find the existing
 * record and update it, or insert it when it does not exist" is a single atomic upsert. No separate read, no race
 * between two instances, no duplicates. The id of the event itself is kept in {@link #eventId}.
 *
 * <p><b>Old events never overwrite newer ones.</b> Kinesis is "at-least-once": after a crash an OLD event can be
 * delivered again, after a newer one was already stored. The writer only applies an event when its
 * {@code eventTimestamp} is the same or newer than the stored one, see {@code TimestampedMongoWriter#upsertIfNewer}.
 * An event delivered twice (same timestamp) just updates the same document again, so the write is idempotent.
 *
 * <p>The audit fields {@code created_at} (first time the device was stored, never changes) and {@code updated_at}
 * (last change) come from {@link BaseDocument}. They are filled by {@code TimestampedMongoWriter}, never by hand.
 *
 * <p>The collection and its indexes are created by Liquibase (db/changelog/changes/001-...), not by annotations here.
 */
@Getter
@Builder
@NoArgsConstructor
@AllArgsConstructor(access = AccessLevel.PRIVATE)
@Document(collection = COLLECTION_DEVICE_EVENTS)
public class DeviceEventDocument extends BaseDocument {

    /** Mongo primary key = deviceId, so there is exactly one document per device. */
    @Id
    private String id;

    /** Id of the event that produced the current state (the LAST event that was applied). */
    private String eventId;

    private String deviceId;
    private String type;
    private Double latitude;
    private Double longitude;
    private Integer batteryLevel;

    /**
     * Time the device says the event happened. It decides which event is "newer". When a message has no timestamp,
     * the time this service received it is used.
     */
    private Instant eventTimestamp;

    /**
     * Time this service processed the event. Together with eventTimestamp this is the end-to-end delay.
     * (created_at is the time of the first database insert, normally almost the same value.)
     */
    private Instant receivedAt;

    /** Where it came from, handy when you debug: which shard and which sequence number. */
    private String shardId;
    private String sequenceNumber;

    public static DeviceEventDocument from(DeviceEvent event, String shardId, String sequenceNumber) {
        Instant now = Instant.now();
        return DeviceEventDocument.builder()
                .id(event.deviceId())
                .eventId(event.eventId())
                .deviceId(event.deviceId())
                .type(event.type())
                .latitude(event.latitude())
                .longitude(event.longitude())
                .batteryLevel(event.batteryLevel())
                .eventTimestamp(event.timestamp() != null ? event.timestamp() : now)
                .receivedAt(now)
                .shardId(shardId)
                .sequenceNumber(sequenceNumber)
                .build();
    }
}
