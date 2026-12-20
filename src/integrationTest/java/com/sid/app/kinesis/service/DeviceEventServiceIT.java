package com.sid.app.kinesis.service;

import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_1;
import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_2;
import static com.sid.app.kinesis.testsupport.TestEvents.T0;
import static com.sid.app.kinesis.testsupport.TestEvents.T1;
import static com.sid.app.kinesis.testsupport.TestEvents.T2;
import static com.sid.app.kinesis.testsupport.TestEvents.T3;
import static com.sid.app.kinesis.testsupport.TestEvents.event;
import static com.sid.app.kinesis.testsupport.TestEvents.record;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import com.sid.app.kinesis.model.DeviceEventDocument;
import com.sid.app.kinesis.model.FailedRecordDocument;
import com.sid.app.kinesis.support.MongoIntegrationTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Query;

/**
 * The consumer logic with the REAL service, the REAL writer and a REAL MongoDB. Only the Kinesis records are made by
 * hand (the full Kinesis flow is KinesisToMongoFlowIT).
 */
@DisplayName("DeviceEventService (real MongoDB)")
class DeviceEventServiceIT extends MongoIntegrationTest {

    private static final String SHARD = "shardId-000000000000";

    @Autowired
    private DeviceEventService service;

    private DeviceEventDocument stored(String deviceId) {
        return mongoTemplate.findById(deviceId, DeviceEventDocument.class);
    }

    private long countDevices() {
        return mongoTemplate.count(new Query(), DeviceEventDocument.class);
    }

    private long countFailed() {
        return mongoTemplate.count(new Query(), FailedRecordDocument.class);
    }

    @Test
    @DisplayName("a batch with events of two devices creates one document per device")
    void batch_createsOneDocumentPerDevice() {
        boolean stored = service.processBatch(SHARD, List.of(
                record(event("e1", DEVICE_1, 90, T1), "1"),
                record(event("e2", DEVICE_2, 70, T1), "2")));

        assertThat(stored).isTrue();
        assertThat(countDevices()).isEqualTo(2);
        assertThat(stored(DEVICE_1).getSequenceNumber()).isEqualTo("1");
        assertThat(stored(DEVICE_2).getShardId()).isEqualTo(SHARD);
    }

    @Test
    @DisplayName("three events of one device in one batch, in mixed order, end as ONE document with the newest values")
    void batch_sameDeviceMixedOrder_keepsNewest() {
        service.processBatch(SHARD, List.of(
                record(event("e3", DEVICE_1, 73, T3), "1"),
                record(event("e1", DEVICE_1, 71, T1), "2"),
                record(event("e2", DEVICE_1, 72, T2), "3")));

        assertThat(countDevices()).isEqualTo(1);
        assertThat(stored(DEVICE_1).getEventId()).isEqualTo("e3");
        assertThat(stored(DEVICE_1).getBatteryLevel()).isEqualTo(73);
    }

    @Test
    @DisplayName("a later batch updates the device, and an even later batch with an old event is ignored")
    void laterBatches_updateAndIgnoreOutdated() {
        service.processBatch(SHARD, List.of(record(event("e1", DEVICE_1, 90, T1), "1")));
        DeviceEventDocument first = stored(DEVICE_1);

        service.processBatch(SHARD, List.of(record(event("e2", DEVICE_1, 80, T2), "2")));
        assertThat(stored(DEVICE_1).getBatteryLevel()).isEqualTo(80);

        boolean stored = service.processBatch(SHARD, List.of(record(event("e0", DEVICE_1, 10, T0), "3")));

        assertThat(stored).as("an outdated event is not an error").isTrue();
        assertThat(countDevices()).isEqualTo(1);
        assertThat(stored(DEVICE_1).getEventId()).isEqualTo("e2");
        assertThat(stored(DEVICE_1).getBatteryLevel()).isEqualTo(80);
        assertThat(stored(DEVICE_1).getCreatedAt()).isEqualTo(first.getCreatedAt());
    }

    @Test
    @DisplayName("invalid JSON is parked in failed_records with payload and reason, device_events stays empty")
    void invalidJson_goesToFailedRecords() {
        boolean stored = service.processBatch(SHARD, List.of(record("{\"this is\": not valid json", "55")));

        assertThat(stored).isTrue();
        assertThat(countDevices()).isZero();
        FailedRecordDocument failed = mongoTemplate.findById(SHARD + ":55", FailedRecordDocument.class);
        assertThat(failed).isNotNull();
        assertThat(failed.getRawPayload()).isEqualTo("{\"this is\": not valid json");
        assertThat(failed.getReason()).isNotBlank();
        assertThat(failed.getCreatedAt()).isNotNull();
    }

    @Test
    @DisplayName("a mixed batch stores the valid device and parks the bad record")
    void mixedBatch_storesValidAndParksInvalid() {
        service.processBatch(SHARD, List.of(
                record("garbage", "1"),
                record(event("e1", DEVICE_1, 90, T1), "2"),
                record("{\"eventId\":\"e9\"}", "3")));

        assertThat(countDevices()).isEqualTo(1);
        assertThat(countFailed()).isEqualTo(2);
    }

    @Test
    @DisplayName("the same bad record delivered twice is stored once")
    void sameBadRecordTwice_isStoredOnce() {
        service.processBatch(SHARD, List.of(record("garbage", "1")));
        service.processBatch(SHARD, List.of(record("garbage", "1")));

        assertThat(countFailed()).isEqualTo(1);
    }

    @Test
    @DisplayName("the same batch delivered twice (crash before the checkpoint) changes nothing")
    void sameBatchTwice_isIdempotent() {
        List<software.amazon.kinesis.retrieval.KinesisClientRecord> batch = List.of(
                record(event("e1", DEVICE_1, 90, T1), "1"),
                record(event("e2", DEVICE_2, 70, T1), "2"));

        service.processBatch(SHARD, batch);
        DeviceEventDocument firstState = stored(DEVICE_1);
        service.processBatch(SHARD, batch);

        assertThat(countDevices()).isEqualTo(2);
        assertThat(stored(DEVICE_1).getBatteryLevel()).isEqualTo(firstState.getBatteryLevel());
        assertThat(stored(DEVICE_1).getCreatedAt()).isEqualTo(firstState.getCreatedAt());
    }
}
