package com.sid.app.kinesis.model;

import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_1;
import static com.sid.app.kinesis.testsupport.TestEvents.T1;
import static com.sid.app.kinesis.testsupport.TestEvents.T2;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import com.sid.app.kinesis.testsupport.TestEvents;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("DeviceEventDocument and BaseDocument")
class DeviceEventDocumentTest {

    @Test
    @DisplayName("the document id is the deviceId, the eventId is a normal field")
    void from_usesDeviceIdAsDocumentId() {
        DeviceEvent event = TestEvents.event("event-1", DEVICE_1, 87, T1);

        DeviceEventDocument document = DeviceEventDocument.from(event, "shardId-000000000000", "4966");

        assertThat(document.getId()).isEqualTo(DEVICE_1);
        assertThat(document.getEventId()).isEqualTo("event-1");
        assertThat(document.getDeviceId()).isEqualTo(DEVICE_1);
    }

    @Test
    @DisplayName("all event values and the Kinesis origin are copied")
    void from_copiesAllValues() {
        DeviceEvent event = TestEvents.event("event-1", DEVICE_1, 87, T1);

        DeviceEventDocument document = DeviceEventDocument.from(event, "shardId-000000000000", "4966");

        assertThat(document.getType()).isEqualTo("GEOLOCATION");
        assertThat(document.getLatitude()).isEqualTo(47.1415);
        assertThat(document.getLongitude()).isEqualTo(9.5215);
        assertThat(document.getBatteryLevel()).isEqualTo(87);
        assertThat(document.getEventTimestamp()).isEqualTo(T1);
        assertThat(document.getShardId()).isEqualTo("shardId-000000000000");
        assertThat(document.getSequenceNumber()).isEqualTo("4966");
        assertThat(document.getReceivedAt()).isNotNull();
    }

    @Test
    @DisplayName("without a timestamp in the message the time of receipt is used, so 'newer' can still be decided")
    void from_withoutTimestamp_usesReceivedAt() {
        DeviceEvent event = new DeviceEvent("event-1", DEVICE_1, null, null, null, null, null);

        DeviceEventDocument document = DeviceEventDocument.from(event, "shard", "1");

        assertThat(document.getEventTimestamp()).isNotNull().isEqualTo(document.getReceivedAt());
    }

    @Test
    @DisplayName("a document that was never written has no audit timestamps")
    void newDocument_hasNoAuditTimestamps() {
        DeviceEventDocument document = DeviceEventDocument.from(TestEvents.event("e", DEVICE_1, 1, T1), "s", "1");

        assertThat(document.getCreatedAt()).isNull();
        assertThat(document.getUpdatedAt()).isNull();
    }

    @Test
    @DisplayName("touch sets created_at and updated_at on the first write")
    void touch_firstWrite_setsBoth() {
        DeviceEventDocument document = DeviceEventDocument.from(TestEvents.event("e", DEVICE_1, 1, T1), "s", "1");

        document.touch(T1);

        assertThat(document.getCreatedAt()).isEqualTo(T1);
        assertThat(document.getUpdatedAt()).isEqualTo(T1);
    }

    @Test
    @DisplayName("touch on a later write moves updated_at but never created_at")
    void touch_laterWrite_keepsCreatedAt() {
        DeviceEventDocument document = DeviceEventDocument.from(TestEvents.event("e", DEVICE_1, 1, T1), "s", "1");
        document.touch(T1);

        Instant later = T2;
        document.touch(later);

        assertThat(document.getCreatedAt()).isEqualTo(T1);
        assertThat(document.getUpdatedAt()).isEqualTo(later);
    }
}
