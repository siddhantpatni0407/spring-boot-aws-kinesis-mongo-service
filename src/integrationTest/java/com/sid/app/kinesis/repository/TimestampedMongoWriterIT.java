package com.sid.app.kinesis.repository;

import static com.sid.app.kinesis.constants.AppConstants.Mongo.FIELD_EVENT_TIMESTAMP;
import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_1;
import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_2;
import static com.sid.app.kinesis.testsupport.TestEvents.T0;
import static com.sid.app.kinesis.testsupport.TestEvents.T1;
import static com.sid.app.kinesis.testsupport.TestEvents.T2;
import static com.sid.app.kinesis.testsupport.TestEvents.event;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.util.List;

import com.sid.app.kinesis.model.DeviceEventDocument;
import com.sid.app.kinesis.model.FailedRecordDocument;
import com.sid.app.kinesis.support.MongoIntegrationTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * The heart of "one document per device": what really happens inside MongoDB when the same device is written again.
 */
@DisplayName("TimestampedMongoWriter (real MongoDB)")
class TimestampedMongoWriterIT extends MongoIntegrationTest {

    @Autowired
    private TimestampedMongoWriter writer;

    private static DeviceEventDocument device(String eventId, String deviceId, int battery,
            java.time.Instant timestamp) {
        return DeviceEventDocument.from(event(eventId, deviceId, battery, timestamp), "shardId-000000000000", "1");
    }

    private DeviceEventDocument stored(String deviceId) {
        return mongoTemplate.findById(deviceId, DeviceEventDocument.class);
    }

    private long countDevices() {
        return mongoTemplate.count(new org.springframework.data.mongodb.core.query.Query(), DeviceEventDocument.class);
    }

    /** Gives the next write a clearly later updated_at (the clock has a resolution of one millisecond). */
    private static void waitForTheClockToMove() throws InterruptedException {
        Thread.sleep(25);
    }

    @Test
    @DisplayName("a new device is INSERTED, created_at and updated_at are equal")
    void newDevice_isInserted() {
        writer.upsertIfNewer(List.of(device("e1", DEVICE_1, 90, T1)), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP);

        DeviceEventDocument document = stored(DEVICE_1);
        assertThat(countDevices()).isEqualTo(1);
        assertThat(document.getEventId()).isEqualTo("e1");
        assertThat(document.getBatteryLevel()).isEqualTo(90);
        assertThat(document.getCreatedAt()).isNotNull().isEqualTo(document.getUpdatedAt());
    }

    @Test
    @DisplayName("a newer event of a known device UPDATES the document: new values, created_at kept, updated_at moved")
    void newerEvent_updatesTheSameDocument() throws Exception {
        writer.upsertIfNewer(List.of(device("e1", DEVICE_1, 90, T1)), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP);
        DeviceEventDocument first = stored(DEVICE_1);
        waitForTheClockToMove();

        writer.upsertIfNewer(List.of(device("e2", DEVICE_1, 80, T2)), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP);

        DeviceEventDocument second = stored(DEVICE_1);
        assertThat(countDevices()).as("still one document for the device").isEqualTo(1);
        assertThat(second.getEventId()).isEqualTo("e2");
        assertThat(second.getBatteryLevel()).isEqualTo(80);
        assertThat(second.getEventTimestamp()).isEqualTo(T2);
        assertThat(second.getCreatedAt()).as("created_at never changes").isEqualTo(first.getCreatedAt());
        assertThat(second.getUpdatedAt()).as("updated_at moves").isAfter(first.getUpdatedAt());
    }

    @Test
    @DisplayName("an OLDER event is ignored without an error: the stored state and updated_at stay")
    void olderEvent_isIgnored() throws Exception {
        writer.upsertIfNewer(List.of(device("new", DEVICE_1, 80, T2)), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP);
        DeviceEventDocument before = stored(DEVICE_1);
        waitForTheClockToMove();

        assertThatCode(() -> writer.upsertIfNewer(List.of(device("old", DEVICE_1, 10, T0)),
                DeviceEventDocument.class, FIELD_EVENT_TIMESTAMP)).doesNotThrowAnyException();

        DeviceEventDocument after = stored(DEVICE_1);
        assertThat(countDevices()).isEqualTo(1);
        assertThat(after.getEventId()).isEqualTo("new");
        assertThat(after.getBatteryLevel()).isEqualTo(80);
        assertThat(after.getUpdatedAt()).isEqualTo(before.getUpdatedAt());
    }

    @Test
    @DisplayName("the SAME event delivered again (same timestamp) is applied again: idempotent, no duplicate")
    void sameEventAgain_isIdempotent() throws Exception {
        writer.upsertIfNewer(List.of(device("e1", DEVICE_1, 90, T1)), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP);
        DeviceEventDocument first = stored(DEVICE_1);
        waitForTheClockToMove();

        writer.upsertIfNewer(List.of(device("e1", DEVICE_1, 90, T1)), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP);

        DeviceEventDocument second = stored(DEVICE_1);
        assertThat(countDevices()).isEqualTo(1);
        assertThat(second.getBatteryLevel()).isEqualTo(90);
        assertThat(second.getCreatedAt()).isEqualTo(first.getCreatedAt());
        assertThat(second.getUpdatedAt()).isAfter(first.getUpdatedAt());
    }

    @Test
    @DisplayName("one batch with a newer, an older and a new device: the right ones are written, no exception")
    void mixedBatch_writesOnlyWhatIsNewer() {
        writer.upsertIfNewer(List.of(device("a1", DEVICE_1, 90, T1), device("b1", DEVICE_2, 70, T2)),
                DeviceEventDocument.class, FIELD_EVENT_TIMESTAMP);

        assertThatCode(() -> writer.upsertIfNewer(List.of(
                device("a2", DEVICE_1, 80, T2), // newer than stored: applied
                device("b0", DEVICE_2, 10, T0), // older than stored: ignored
                device("c1", "TAG-1003", 60, T1)), // unknown device: inserted
                DeviceEventDocument.class, FIELD_EVENT_TIMESTAMP)).doesNotThrowAnyException();

        assertThat(countDevices()).isEqualTo(3);
        assertThat(stored(DEVICE_1).getEventId()).isEqualTo("a2");
        assertThat(stored(DEVICE_2).getEventId()).as("older event ignored").isEqualTo("b1");
        assertThat(stored("TAG-1003").getEventId()).isEqualTo("c1");
    }

    @Test
    @DisplayName("writing one device never touches another device")
    void otherDevices_areNotTouched() {
        writer.upsertIfNewer(List.of(device("b1", DEVICE_2, 70, T1)), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP);
        DeviceEventDocument before = stored(DEVICE_2);

        writer.upsertIfNewer(List.of(device("a1", DEVICE_1, 90, T2)), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP);

        assertThat(stored(DEVICE_2).getUpdatedAt()).isEqualTo(before.getUpdatedAt());
    }

    @Test
    @DisplayName("upsertAll (no 'newer' rule) always replaces the content, created_at is still kept")
    void upsertAll_replacesEvenWithOlderContent() throws Exception {
        writer.upsertAll(List.of(device("e2", DEVICE_1, 80, T2)), DeviceEventDocument.class);
        DeviceEventDocument first = stored(DEVICE_1);
        waitForTheClockToMove();

        writer.upsertAll(List.of(device("e0", DEVICE_1, 10, T0)), DeviceEventDocument.class);

        DeviceEventDocument second = stored(DEVICE_1);
        assertThat(second.getEventId()).isEqualTo("e0");
        assertThat(second.getCreatedAt()).isEqualTo(first.getCreatedAt());
    }

    @Test
    @DisplayName("a failed record that is seen twice stays ONE document, created_at kept, updated_at moved")
    void failedRecord_writtenTwice_isOneDocument() throws Exception {
        writer.upsert(new FailedRecordDocument("shard-1", "77", "{bad", "reason"), FailedRecordDocument.class);
        FailedRecordDocument first = mongoTemplate.findById("shard-1:77", FailedRecordDocument.class);
        waitForTheClockToMove();

        writer.upsert(new FailedRecordDocument("shard-1", "77", "{bad", "reason"), FailedRecordDocument.class);

        FailedRecordDocument second = mongoTemplate.findById("shard-1:77", FailedRecordDocument.class);
        assertThat(mongoTemplate.count(new org.springframework.data.mongodb.core.query.Query(),
                FailedRecordDocument.class)).isEqualTo(1);
        assertThat(second.getCreatedAt()).isEqualTo(first.getCreatedAt());
        assertThat(second.getUpdatedAt()).isAfter(first.getUpdatedAt());
    }

    @Test
    @DisplayName("the audit fields are stored in MongoDB as created_at / updated_at (snake_case) dates")
    void auditFields_areStoredInSnakeCase() {
        writer.upsertIfNewer(List.of(device("e1", DEVICE_1, 90, T1)), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP);

        org.bson.Document raw = mongoTemplate.getCollection("device_events")
                .find(new org.bson.Document("_id", DEVICE_1)).first();

        assertThat(raw).isNotNull();
        assertThat(raw.get("created_at")).isInstanceOf(java.util.Date.class);
        assertThat(raw.get("updated_at")).isInstanceOf(java.util.Date.class);
        assertThat(raw).doesNotContainKeys("createdAt", "updatedAt");
    }

    @Test
    @DisplayName("an empty list is a no-op")
    void emptyList_isNoOp() {
        writer.upsertIfNewer(List.of(), DeviceEventDocument.class, FIELD_EVENT_TIMESTAMP);

        assertThat(countDevices()).isZero();
    }
}
