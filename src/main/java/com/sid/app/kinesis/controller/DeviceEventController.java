package com.sid.app.kinesis.controller;

import static com.sid.app.kinesis.constants.AppConstants.Api.BASE_PATH;
import static com.sid.app.kinesis.constants.AppConstants.Api.DEFAULT_LIMIT;
import static com.sid.app.kinesis.constants.AppConstants.Api.DEFAULT_RAW_PARTITION_KEY;
import static com.sid.app.kinesis.constants.AppConstants.Api.JSON_ERROR;
import static com.sid.app.kinesis.constants.AppConstants.Api.JSON_FAILED_RECORDS;
import static com.sid.app.kinesis.constants.AppConstants.Api.JSON_MESSAGE;
import static com.sid.app.kinesis.constants.AppConstants.Api.JSON_SEQUENCE_NUMBER;
import static com.sid.app.kinesis.constants.AppConstants.Api.JSON_SHARD_ID;
import static com.sid.app.kinesis.constants.AppConstants.Api.JSON_STORED_EVENTS;
import static com.sid.app.kinesis.constants.AppConstants.Api.MAX_LIMIT;
import static com.sid.app.kinesis.constants.AppConstants.Api.MIN_LIMIT;
import static com.sid.app.kinesis.constants.AppConstants.Api.MSG_DEVICE_ID_REQUIRED;
import static com.sid.app.kinesis.constants.AppConstants.Api.MSG_KINESIS_DISABLED;
import static com.sid.app.kinesis.constants.AppConstants.Api.MSG_PUBLISHED;
import static com.sid.app.kinesis.constants.AppConstants.Api.PATH_DEVICE_EVENTS;
import static com.sid.app.kinesis.constants.AppConstants.Api.PATH_EVENTS;
import static com.sid.app.kinesis.constants.AppConstants.Api.PATH_FAILED;
import static com.sid.app.kinesis.constants.AppConstants.Api.PATH_PUBLISH;
import static com.sid.app.kinesis.constants.AppConstants.Api.PATH_PUBLISH_RAW;
import static com.sid.app.kinesis.constants.AppConstants.Api.PATH_STATS;
import static com.sid.app.kinesis.constants.AppConstants.Mongo.FIELD_RECEIVED_AT;

import java.util.List;
import java.util.Map;

import com.sid.app.kinesis.model.DeviceEvent;
import com.sid.app.kinesis.model.DeviceEventDocument;
import com.sid.app.kinesis.model.FailedRecordDocument;
import com.sid.app.kinesis.producer.DeviceEventProducer;
import com.sid.app.kinesis.repository.DeviceEventRepository;
import com.sid.app.kinesis.repository.FailedRecordRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import software.amazon.awssdk.services.kinesis.model.PutRecordResponse;

/**
 * REST API used to test the demo.
 * <ul>
 *   <li>{@code POST /api/publish}: put an event INTO Kinesis (what a device would do)
 *   <li>{@code POST /api/publish/raw}: put arbitrary text INTO Kinesis (to test bad messages)
 *   <li>{@code GET /api/events}: read what the consumer stored IN MongoDB (one entry per device)
 *   <li>{@code GET /api/devices/{id}/events}: the stored state of one device
 *   <li>{@code GET /api/failed}: records that could not be parsed
 *   <li>{@code GET /api/stats}: counts
 * </ul>
 * Reading never touches Kinesis. It only shows the result of the consume-and-store flow.
 * Paths, parameters and JSON keys are constants in {@code AppConstants.Api}.
 */
@Slf4j
@RestController
@RequestMapping(BASE_PATH)
@RequiredArgsConstructor
public class DeviceEventController {

    private final DeviceEventRepository eventRepository;
    private final FailedRecordRepository failedRecordRepository;
    // Optional: the producer bean only exists when demo.kinesis.enabled=true
    private final ObjectProvider<DeviceEventProducer> producerProvider;

    /**
     * {@code POST /api/publish}: sends ONE event to the Kinesis stream (this is what a device would do).
     *
     * <p>Only {@code deviceId} is required. Missing fields are filled in: {@code eventId} (random UUID),
     * {@code type} ("GEOLOCATION") and {@code timestamp} (now). MongoDB keeps ONE document per device: publishing
     * again for the same {@code deviceId} UPDATES that document (new position, battery, {@code updated_at}) instead of
     * creating a new one. An event with an older {@code timestamp} than the stored one is ignored.
     *
     * <p>The event is NOT written to MongoDB here. It travels through Kinesis and the consumer stores it a moment
     * later, so the answer is "202 Accepted" with the shard and sequence number Kinesis assigned.
     *
     * <p>Example body: {@code {"deviceId":"TAG-1001","latitude":47.14,"longitude":9.52,"batteryLevel":87}}
     *
     * @return 202 with shard and sequence number, 400 when deviceId is missing, 503 when Kinesis is disabled
     */
    @PostMapping(PATH_PUBLISH)
    public ResponseEntity<Map<String, Object>> publish(@RequestBody DeviceEvent event) throws Exception {
        DeviceEventProducer producer = producerProvider.getIfAvailable();
        if (producer == null) {
            return kinesisDisabled();
        }
        if (event.deviceId() == null || event.deviceId().isBlank()) {
            log.warn("Publish rejected: deviceId is missing");
            return ResponseEntity.badRequest().body(Map.of(JSON_ERROR, MSG_DEVICE_ID_REQUIRED));
        }
        PutRecordResponse response = producer.publish(event);
        return ResponseEntity.accepted().body(Map.of(
                JSON_MESSAGE, MSG_PUBLISHED,
                JSON_SHARD_ID, response.shardId(),
                JSON_SEQUENCE_NUMBER, response.sequenceNumber()));
    }

    /**
     * {@code POST /api/publish/raw?partitionKey=bad}: sends the request body to Kinesis exactly as it is, without
     * any validation. Use it to simulate a broken producer: send invalid JSON and the consumer puts the record into
     * the {@code failed_records} collection instead of crashing.
     *
     * @param partitionKey decides the shard (same key = same shard = same order)
     * @param body         any text
     */
    @PostMapping(PATH_PUBLISH_RAW)
    public ResponseEntity<Map<String, Object>> publishRaw(
            @RequestParam(defaultValue = DEFAULT_RAW_PARTITION_KEY) String partitionKey, @RequestBody String body) {
        DeviceEventProducer producer = producerProvider.getIfAvailable();
        if (producer == null) {
            return kinesisDisabled();
        }
        PutRecordResponse response = producer.putRaw(partitionKey, body);
        log.info("Published raw payload partitionKey={} -> shard={} seq={}",
                partitionKey, response.shardId(), response.sequenceNumber());
        return ResponseEntity.accepted().body(Map.of(
                JSON_SHARD_ID, response.shardId(),
                JSON_SEQUENCE_NUMBER, response.sequenceNumber()));
    }

    /**
     * {@code GET /api/events?limit=20}: the devices the consumer has stored in MongoDB (one document per device,
     * holding its latest event), most recently updated first (sorted by {@code receivedAt}, served by the index
     * idx_received_at). Step 2 of every test.
     *
     * @param limit number of events, 1 to 200 (values outside this range are corrected)
     */
    @GetMapping(PATH_EVENTS)
    public List<DeviceEventDocument> events(@RequestParam(defaultValue = DEFAULT_LIMIT) int limit) {
        int size = clamp(limit);
        List<DeviceEventDocument> result = eventRepository
                .findAll(PageRequest.of(0, size, Sort.by(Sort.Direction.DESC, FIELD_RECEIVED_AT)))
                .getContent();
        log.debug("Returning {} event(s) (limit={})", result.size(), size);
        return result;
    }

    /**
     * {@code GET /api/devices/{deviceId}/events?limit=20}: the stored state of ONE device. The list holds at most
     * one entry (one document per device), an empty list means the device is unknown.
     */
    @GetMapping(PATH_DEVICE_EVENTS)
    public List<DeviceEventDocument> eventsOfDevice(
            @PathVariable String deviceId, @RequestParam(defaultValue = DEFAULT_LIMIT) int limit) {
        int size = clamp(limit);
        List<DeviceEventDocument> result = eventRepository
                .findByDeviceIdOrderByEventTimestampDesc(deviceId, PageRequest.of(0, size));
        log.debug("Returning {} event(s) for device {} (limit={})", result.size(), deviceId, size);
        return result;
    }

    /**
     * {@code GET /api/failed}: records the consumer could not process (the "dead letter" collection).
     */
    @GetMapping(PATH_FAILED)
    public List<FailedRecordDocument> failed() {
        List<FailedRecordDocument> result = failedRecordRepository.findAll();
        log.debug("Returning {} failed record(s)", result.size());
        return result;
    }

    /**
     * {@code GET /api/stats}: how many events and failed records are in MongoDB. Quickest way to see progress.
     */
    @GetMapping(PATH_STATS)
    public Map<String, Long> stats() {
        return Map.of(
                JSON_STORED_EVENTS, eventRepository.count(),
                JSON_FAILED_RECORDS, failedRecordRepository.count());
    }

    private ResponseEntity<Map<String, Object>> kinesisDisabled() {
        log.warn("Publish rejected: Kinesis is disabled (KINESIS_ENABLED=false)");
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(Map.of(JSON_ERROR, MSG_KINESIS_DISABLED));
    }

    private int clamp(int limit) {
        return Math.min(Math.max(limit, MIN_LIMIT), MAX_LIMIT);
    }
}
