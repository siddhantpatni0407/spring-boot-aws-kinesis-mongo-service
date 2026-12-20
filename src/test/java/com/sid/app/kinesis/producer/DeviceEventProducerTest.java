package com.sid.app.kinesis.producer;

import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_1;
import static com.sid.app.kinesis.testsupport.TestEvents.MAPPER;
import static com.sid.app.kinesis.testsupport.TestEvents.T1;
import static com.sid.app.kinesis.testsupport.TestEvents.event;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

import com.sid.app.kinesis.config.KinesisProperties;
import com.sid.app.kinesis.model.DeviceEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.awssdk.services.kinesis.KinesisAsyncClient;
import software.amazon.awssdk.services.kinesis.model.PutRecordRequest;
import software.amazon.awssdk.services.kinesis.model.PutRecordResponse;

@ExtendWith(MockitoExtension.class)
@DisplayName("DeviceEventProducer")
class DeviceEventProducerTest {

    @Mock
    private KinesisAsyncClient kinesisClient;

    private DeviceEventProducer producer;

    @BeforeEach
    void setUp() {
        KinesisProperties properties = new KinesisProperties(true, "demo-device-events", "app", "eu-west-1", "", null,
                null, true, 1, "TRIM_HORIZON", false, false, 3);
        producer = new DeviceEventProducer(kinesisClient, properties, MAPPER);
        when(kinesisClient.putRecord(any(PutRecordRequest.class))).thenReturn(CompletableFuture.completedFuture(
                PutRecordResponse.builder().shardId("shardId-000000000000").sequenceNumber("4966").build()));
    }

    private PutRecordRequest sentRequest() {
        ArgumentCaptor<PutRecordRequest> request = ArgumentCaptor.forClass(PutRecordRequest.class);
        verify(kinesisClient).putRecord(request.capture());
        return request.getValue();
    }

    @Test
    @DisplayName("the partition key is the deviceId, so all events of a device stay in order on one shard")
    void publish_usesDeviceIdAsPartitionKey() throws Exception {
        producer.publish(event("e1", DEVICE_1, 90, T1));

        PutRecordRequest request = sentRequest();
        assertThat(request.partitionKey()).isEqualTo(DEVICE_1);
        assertThat(request.streamName()).isEqualTo("demo-device-events");
    }

    @Test
    @DisplayName("the event is sent as JSON with all its values")
    void publish_sendsEventAsJson() throws Exception {
        producer.publish(event("e1", DEVICE_1, 90, T1));

        DeviceEvent sent = MAPPER.readValue(sentRequest().data().asUtf8String(), DeviceEvent.class);
        assertThat(sent).isEqualTo(event("e1", DEVICE_1, 90, T1));
    }

    @Test
    @DisplayName("missing eventId, type and timestamp are filled in")
    void publish_fillsInDefaults() throws Exception {
        Instant before = Instant.now();

        producer.publish(new DeviceEvent(null, DEVICE_1, null, null, null, null, null));

        DeviceEvent sent = MAPPER.readValue(sentRequest().data().asUtf8String(), DeviceEvent.class);
        assertThat(sent.eventId()).isNotBlank();
        assertThat(sent.type()).isEqualTo("GEOLOCATION");
        assertThat(sent.timestamp()).isAfterOrEqualTo(before.minusSeconds(1));
    }

    @Test
    @DisplayName("values that are given are not overwritten")
    void publish_keepsGivenValues() throws Exception {
        producer.publish(new DeviceEvent("my-id", DEVICE_1, "BATTERY", 1.0, 2.0, 50, T1));

        DeviceEvent sent = MAPPER.readValue(sentRequest().data().asUtf8String(), DeviceEvent.class);
        assertThat(sent.eventId()).isEqualTo("my-id");
        assertThat(sent.type()).isEqualTo("BATTERY");
        assertThat(sent.timestamp()).isEqualTo(T1);
    }

    @Test
    @DisplayName("the answer of Kinesis (shard, sequence number) is handed back")
    void publish_returnsKinesisAnswer() throws Exception {
        PutRecordResponse response = producer.publish(event("e1", DEVICE_1, 90, T1));

        assertThat(response.shardId()).isEqualTo("shardId-000000000000");
        assertThat(response.sequenceNumber()).isEqualTo("4966");
    }

    @Test
    @DisplayName("putRaw sends any text unchanged, even invalid JSON")
    void putRaw_sendsTextUnchanged() {
        producer.putRaw("bad", "{\"this is\": not valid json");

        PutRecordRequest request = sentRequest();
        assertThat(request.partitionKey()).isEqualTo("bad");
        assertThat(request.data().asUtf8String()).isEqualTo("{\"this is\": not valid json");
    }
}
