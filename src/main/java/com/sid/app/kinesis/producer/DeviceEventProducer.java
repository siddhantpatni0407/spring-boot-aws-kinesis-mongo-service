package com.sid.app.kinesis.producer;

import static com.sid.app.kinesis.constants.AppConstants.Config.ENABLED;
import static com.sid.app.kinesis.constants.AppConstants.Config.KINESIS_PREFIX;
import static com.sid.app.kinesis.constants.AppConstants.Config.TRUE;
import static com.sid.app.kinesis.constants.AppConstants.Kinesis.DEFAULT_EVENT_TYPE;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import com.sid.app.kinesis.config.KinesisProperties;
import com.sid.app.kinesis.model.DeviceEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.kinesis.KinesisAsyncClient;
import software.amazon.awssdk.services.kinesis.model.PutRecordRequest;
import software.amazon.awssdk.services.kinesis.model.PutRecordResponse;
import tools.jackson.databind.ObjectMapper;

/**
 * Test helper that PUTS events INTO the stream, so you can try the demo without any AWS CLI.
 * In the real system the producers are the IoT devices / upstream pipeline, not this service.
 */
@Slf4j
@Service
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = KINESIS_PREFIX, name = ENABLED, havingValue = TRUE)
public class DeviceEventProducer {

    private final KinesisAsyncClient kinesisClient;
    private final KinesisProperties props;
    private final ObjectMapper objectMapper;

    /**
     * Sends one event.
     *
     * <p>The <b>partition key</b> decides the shard: Kinesis hashes it, so all events with the same
     * key land on the same shard and keep their order. We use the deviceId, which means "all events
     * of one device are processed in order by one consumer".
     */
    public PutRecordResponse publish(DeviceEvent event) {
        DeviceEvent complete = new DeviceEvent(
                event.eventId() != null ? event.eventId() : UUID.randomUUID().toString(),
                event.deviceId(),
                event.type() != null ? event.type() : DEFAULT_EVENT_TYPE,
                event.latitude(),
                event.longitude(),
                event.batteryLevel(),
                event.timestamp() != null ? event.timestamp() : Instant.now());

        PutRecordResponse response = putRaw(complete.deviceId(), objectMapper.writeValueAsString(complete));
        log.info("Published event eventId={} deviceId={} -> shard={} seq={}",
                complete.eventId(), complete.deviceId(), response.shardId(), response.sequenceNumber());
        return response;
    }

    /** Sends any text as-is. Used to demonstrate how invalid messages end up in failed_records. */
    public PutRecordResponse putRaw(String partitionKey, String payload) {
        log.debug("PutRecord stream={} partitionKey={} bytes={}",
                props.streamName(), partitionKey, payload.length());
        return kinesisClient.putRecord(PutRecordRequest.builder()
                .streamName(props.streamName())
                .partitionKey(partitionKey)
                .data(SdkBytes.fromString(payload, StandardCharsets.UTF_8))
                .build())
                .join();
    }
}
