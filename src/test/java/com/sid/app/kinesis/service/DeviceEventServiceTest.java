package com.sid.app.kinesis.service;

import static com.sid.app.kinesis.constants.AppConstants.Mongo.FIELD_EVENT_TIMESTAMP;
import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_1;
import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_2;
import static com.sid.app.kinesis.testsupport.TestEvents.MAPPER;
import static com.sid.app.kinesis.testsupport.TestEvents.T0;
import static com.sid.app.kinesis.testsupport.TestEvents.T1;
import static com.sid.app.kinesis.testsupport.TestEvents.T2;
import static com.sid.app.kinesis.testsupport.TestEvents.event;
import static com.sid.app.kinesis.testsupport.TestEvents.record;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import java.util.Collection;
import java.util.List;

import com.sid.app.kinesis.config.KinesisProperties;
import com.sid.app.kinesis.model.DeviceEventDocument;
import com.sid.app.kinesis.model.FailedRecordDocument;
import com.sid.app.kinesis.repository.TimestampedMongoWriter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.kinesis.retrieval.KinesisClientRecord;

/**
 * The business logic of the consumer: raw Kinesis records in, MongoDB documents out. MongoDB itself is a mock here,
 * the real writes are tested in the integration tests.
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("DeviceEventService")
class DeviceEventServiceTest {

    private static final String SHARD = "shardId-000000000000";

    @Mock
    private TimestampedMongoWriter mongoWriter;

    @Captor
    private ArgumentCaptor<Collection<DeviceEventDocument>> storedDocuments;

    @Captor
    private ArgumentCaptor<FailedRecordDocument> failedDocument;

    private DeviceEventService service;

    @BeforeEach
    void setUp() {
        // maxDbRetries = 2 keeps the tests that wait between two attempts short (one pause of 0.5 s).
        KinesisProperties properties = new KinesisProperties(true, "stream", "app", "eu-west-1", "", null, null, true,
                1, "TRIM_HORIZON", false, false, 2);
        service = new DeviceEventService(MAPPER, mongoWriter, properties);
    }

    private List<DeviceEventDocument> documentsWritten() {
        verify(mongoWriter).upsertIfNewer(storedDocuments.capture(), eq(DeviceEventDocument.class),
                eq(FIELD_EVENT_TIMESTAMP));
        return List.copyOf(storedDocuments.getValue());
    }

    @Test
    @DisplayName("a valid record is stored as ONE document per device (_id = deviceId)")
    void processBatch_validRecord_storesDocumentKeyedByDeviceId() {
        boolean stored = service.processBatch(SHARD, List.of(record(event("e1", DEVICE_1, 90, T1), "100")));

        assertThat(stored).isTrue();
        List<DeviceEventDocument> documents = documentsWritten();
        assertThat(documents).hasSize(1);
        DeviceEventDocument document = documents.get(0);
        assertThat(document.getId()).isEqualTo(DEVICE_1);
        assertThat(document.getEventId()).isEqualTo("e1");
        assertThat(document.getBatteryLevel()).isEqualTo(90);
        assertThat(document.getShardId()).isEqualTo(SHARD);
        assertThat(document.getSequenceNumber()).isEqualTo("100");
        verify(mongoWriter, never()).upsert(any(FailedRecordDocument.class), eq(FailedRecordDocument.class));
    }

    @Test
    @DisplayName("events of different devices all get their own document")
    void processBatch_differentDevices_storesOneDocumentEach() {
        service.processBatch(SHARD, List.of(
                record(event("e1", DEVICE_1, 90, T1), "1"),
                record(event("e2", DEVICE_2, 80, T1), "2")));

        assertThat(documentsWritten()).extracting(DeviceEventDocument::getId)
                .containsExactlyInAnyOrder(DEVICE_1, DEVICE_2);
    }

    @Test
    @DisplayName("several events of one device in one batch are reduced to the newest (oldest first)")
    void processBatch_sameDevice_keepsNewestWhenOldestComesFirst() {
        service.processBatch(SHARD, List.of(
                record(event("e1", DEVICE_1, 90, T1), "1"),
                record(event("e2", DEVICE_1, 80, T2), "2")));

        List<DeviceEventDocument> documents = documentsWritten();
        assertThat(documents).hasSize(1);
        assertThat(documents.get(0).getEventId()).isEqualTo("e2");
        assertThat(documents.get(0).getBatteryLevel()).isEqualTo(80);
    }

    @Test
    @DisplayName("several events of one device in one batch are reduced to the newest (newest first)")
    void processBatch_sameDevice_keepsNewestWhenNewestComesFirst() {
        service.processBatch(SHARD, List.of(
                record(event("e2", DEVICE_1, 80, T2), "1"),
                record(event("e1", DEVICE_1, 90, T1), "2")));

        List<DeviceEventDocument> documents = documentsWritten();
        assertThat(documents).hasSize(1);
        assertThat(documents.get(0).getEventId()).isEqualTo("e2");
    }

    @Test
    @DisplayName("on equal timestamps the later record of the batch wins")
    void processBatch_sameDeviceSameTimestamp_laterRecordWins() {
        service.processBatch(SHARD, List.of(
                record(event("first", DEVICE_1, 90, T1), "1"),
                record(event("second", DEVICE_1, 80, T1), "2")));

        assertThat(documentsWritten()).singleElement()
                .extracting(DeviceEventDocument::getEventId).isEqualTo("second");
    }

    @Test
    @DisplayName("an invalid JSON record goes to failed_records, nothing is written to device_events")
    void processBatch_invalidJson_savedAsFailedRecord() {
        boolean stored = service.processBatch(SHARD, List.of(record("{\"this is\": not valid json", "55")));

        assertThat(stored).isTrue();
        verify(mongoWriter).upsert(failedDocument.capture(), eq(FailedRecordDocument.class));
        FailedRecordDocument failed = failedDocument.getValue();
        assertThat(failed.getId()).isEqualTo(SHARD + ":55");
        assertThat(failed.getRawPayload()).isEqualTo("{\"this is\": not valid json");
        assertThat(failed.getReason()).isNotBlank();
        verify(mongoWriter, never()).upsertIfNewer(any(), any(), any());
    }

    @ParameterizedTest(name = "[{index}] payload {0} -> reason contains \"{1}\"")
    @CsvSource(delimiter = '|', value = {
            "{\"deviceId\":\"TAG-1001\"} | eventId is required",
            "{\"eventId\":\"  \",\"deviceId\":\"TAG-1001\"} | eventId is required",
            "{\"eventId\":\"e1\"} | deviceId is required",
            "{\"eventId\":\"e1\",\"deviceId\":\"\"} | deviceId is required"
    })
    @DisplayName("a record without eventId or deviceId is rejected and stored as failed record")
    void processBatch_missingIds_savedAsFailedRecord(String payload, String expectedReason) {
        boolean stored = service.processBatch(SHARD, List.of(record(payload, "9")));

        assertThat(stored).isTrue();
        verify(mongoWriter).upsert(failedDocument.capture(), eq(FailedRecordDocument.class));
        assertThat(failedDocument.getValue().getReason()).contains(expectedReason);
        verify(mongoWriter, never()).upsertIfNewer(any(), any(), any());
    }

    @Test
    @DisplayName("a mixed batch stores the valid event AND parks the invalid one")
    void processBatch_mixedBatch_storesValidAndParksInvalid() {
        boolean stored = service.processBatch(SHARD, List.of(
                record("not json at all", "1"),
                record(event("e1", DEVICE_1, 90, T1), "2")));

        assertThat(stored).isTrue();
        assertThat(documentsWritten()).singleElement().extracting(DeviceEventDocument::getId).isEqualTo(DEVICE_1);
        verify(mongoWriter).upsert(any(FailedRecordDocument.class), eq(FailedRecordDocument.class));
    }

    @Test
    @DisplayName("unknown fields in the message are ignored (producers may add fields)")
    void processBatch_unknownFields_ignored() {
        String payload = "{\"eventId\":\"e1\",\"deviceId\":\"TAG-1001\",\"firmware\":\"1.2.3\",\"timestamp\":\""
                + T1 + "\"}";

        boolean stored = service.processBatch(SHARD, List.of(record(payload, "1")));

        assertThat(stored).isTrue();
        assertThat(documentsWritten()).singleElement().extracting(DeviceEventDocument::getEventTimestamp)
                .isEqualTo(T1);
    }

    @Test
    @DisplayName("an empty batch writes nothing and counts as stored")
    void processBatch_emptyBatch_returnsTrueWithoutWriting() {
        boolean stored = service.processBatch(SHARD, List.of());

        assertThat(stored).isTrue();
        verifyNoInteractions(mongoWriter);
    }

    @Test
    @DisplayName("a transient MongoDB failure is retried and then succeeds")
    void processBatch_mongoFailsOnce_retriesAndSucceeds() {
        doThrow(new IllegalStateException("connection reset")).doNothing()
                .when(mongoWriter).upsertIfNewer(any(), eq(DeviceEventDocument.class), eq(FIELD_EVENT_TIMESTAMP));

        boolean stored = service.processBatch(SHARD, List.of(record(event("e1", DEVICE_1, 90, T1), "1")));

        assertThat(stored).isTrue();
        verify(mongoWriter, times(2)).upsertIfNewer(any(), eq(DeviceEventDocument.class),
                eq(FIELD_EVENT_TIMESTAMP));
    }

    @Test
    @DisplayName("when MongoDB keeps failing the batch is reported as NOT stored (so it is not checkpointed)")
    void processBatch_mongoKeepsFailing_returnsFalse() {
        doThrow(new IllegalStateException("mongo down")).when(mongoWriter)
                .upsertIfNewer(any(), eq(DeviceEventDocument.class), eq(FIELD_EVENT_TIMESTAMP));

        boolean stored = service.processBatch(SHARD, List.of(record(event("e1", DEVICE_1, 90, T1), "1")));

        assertThat(stored).isFalse();
        verify(mongoWriter, times(2)).upsertIfNewer(any(), eq(DeviceEventDocument.class),
                eq(FIELD_EVENT_TIMESTAMP));
    }

    @Test
    @DisplayName("a failing dead-letter store never breaks the main flow")
    void processBatch_failedRecordStoreThrows_isSwallowed() {
        doThrow(new IllegalStateException("mongo down")).when(mongoWriter)
                .upsert(any(FailedRecordDocument.class), eq(FailedRecordDocument.class));

        boolean stored = service.processBatch(SHARD, List.of(record("garbage", "1")));

        assertThat(stored).isTrue();
    }

    @Test
    @DisplayName("an event older than the batch partner is not written (reduced before the database)")
    void processBatch_olderEventOfSameDevice_notWritten() {
        service.processBatch(SHARD, List.of(
                record(event("new", DEVICE_1, 80, T2), "1"),
                record(event("old", DEVICE_1, 10, T0), "2")));

        assertThat(documentsWritten()).singleElement().extracting(DeviceEventDocument::getEventId)
                .isEqualTo("new");
    }

    @Test
    @DisplayName("payload bytes are read as UTF-8")
    void processBatch_utf8Payload_isDecodedCorrectly() {
        KinesisClientRecord record = record("{\"eventId\":\"e1\",\"deviceId\":\"TAG-ä\",\"type\":\"POSITION-€\"}", "1");

        service.processBatch(SHARD, List.of(record));

        assertThat(documentsWritten()).singleElement().satisfies(document -> {
            assertThat(document.getId()).isEqualTo("TAG-ä");
            assertThat(document.getType()).isEqualTo("POSITION-€");
        });
    }
}
