package com.sid.app.kinesis.testsupport;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

import com.sid.app.kinesis.model.DeviceEvent;
import software.amazon.kinesis.retrieval.KinesisClientRecord;
import tools.jackson.databind.json.JsonMapper;

/**
 * Test data used by the unit tests AND the integration tests (the integration tests have this class on their
 * classpath too). One place for "a device event", "its JSON" and "a Kinesis record that carries it".
 */
public final class TestEvents {

    public static final String DEVICE_1 = "TAG-1001";
    public static final String DEVICE_2 = "TAG-1002";

    /** Four points in time, in order. Tests say "T2 is newer than T1" instead of repeating dates. */
    public static final Instant T0 = Instant.parse("2026-12-20T09:00:00Z");
    public static final Instant T1 = Instant.parse("2026-12-20T10:00:00Z");
    public static final Instant T2 = Instant.parse("2026-12-20T11:00:00Z");
    public static final Instant T3 = Instant.parse("2026-12-20T12:00:00Z");

    /**
     * Jackson 3 mapper. Its defaults are the ones of the application: dates as ISO text, unknown fields ignored, java.time
     * supported without an extra module.
     */
    public static final JsonMapper MAPPER = JsonMapper.builder().build();

    private TestEvents() {
    }

    public static DeviceEvent event(String eventId, String deviceId, int batteryLevel, Instant timestamp) {
        return new DeviceEvent(eventId, deviceId, "GEOLOCATION", 47.1415, 9.5215, batteryLevel, timestamp);
    }

    public static String json(DeviceEvent event) {
        return MAPPER.writeValueAsString(event);
    }

    /** A record as KCL hands it to the processor: bytes plus a sequence number. */
    public static KinesisClientRecord record(String payload, String sequenceNumber) {
        return KinesisClientRecord.builder()
                .sequenceNumber(sequenceNumber)
                .partitionKey("test")
                .data(ByteBuffer.wrap(payload.getBytes(StandardCharsets.UTF_8)))
                .build();
    }

    public static KinesisClientRecord record(DeviceEvent event, String sequenceNumber) {
        return record(json(event), sequenceNumber);
    }
}
