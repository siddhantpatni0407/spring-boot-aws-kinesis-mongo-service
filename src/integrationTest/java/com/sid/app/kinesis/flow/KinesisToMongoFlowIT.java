package com.sid.app.kinesis.flow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import com.sid.app.kinesis.model.DeviceEventDocument;
import com.sid.app.kinesis.model.FailedRecordDocument;
import com.sid.app.kinesis.support.TestContainers;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * The WHOLE flow of the service with real infrastructure in Docker:
 *
 * <pre>
 *   POST /api/publish  ->  Kinesis (LocalStack)  ->  KCL consumer  ->  service  ->  MongoDB
 * </pre>
 *
 * Nothing is mocked. The application starts as it does in production: Liquibase, the Kinesis stream, the DynamoDB lease
 * table and the KCL scheduler. The first record needs about a minute because KCL first creates its lease table and takes
 * the lease of the shard, so the tests wait (Awaitility) up to three minutes for it. They run in a fixed order and share
 * one running application, because starting it is the slow part.
 */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
@Testcontainers(disabledWithoutDocker = true)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@DisplayName("Kinesis -> consumer -> MongoDB (LocalStack + MongoDB in Docker)")
class KinesisToMongoFlowIT {

    private static final String DEVICE = "TAG-FLOW-1";
    private static final String OTHER_DEVICE = "TAG-FLOW-2";
    private static final Duration KCL_STARTUP = Duration.ofMinutes(3);
    private static final Duration NORMAL = Duration.ofSeconds(45);

    private static final ParameterizedTypeReference<Map<String, Object>> MAP = new ParameterizedTypeReference<>() {
    };
    private static final ParameterizedTypeReference<List<Map<String, Object>>> LIST_OF_MAPS = new ParameterizedTypeReference<>() {
    };

    /** Port of the application that this test started (random, so it never clashes with a running service). */
    @LocalServerPort
    private int port;

    /** Spring Boot 4 no longer has TestRestTemplate in the standard test starter, a plain RestClient does the job. */
    private RestClient rest;

    @Autowired
    private MongoTemplate mongoTemplate;

    @BeforeEach
    void createRestClient() {
        rest = RestClient.create("http://localhost:" + port);
    }

    @DynamicPropertySource
    static void infrastructure(DynamicPropertyRegistry registry) {
        String mongoUri = TestContainers.mongoUri("kinesis_flow_it");
        String localStack = TestContainers.localStackEndpoint();
        registry.add("spring.mongodb.uri", () -> mongoUri);
        registry.add("demo.liquibase.url", () -> mongoUri);
        registry.add("demo.kinesis.enabled", () -> "true");
        registry.add("demo.kinesis.endpoint", () -> localStack);
        registry.add("demo.kinesis.stream-name", () -> "it-device-events");
        registry.add("demo.kinesis.application-name", () -> "it-consumer");
        registry.add("demo.kinesis.create-stream-if-missing", () -> "true");
        registry.add("demo.kinesis.shard-count", () -> "1");
        registry.add("demo.kinesis.initial-position", () -> "TRIM_HORIZON");
        registry.add("demo.kinesis.metrics-enabled", () -> "false");
    }

    private ResponseEntity<Map<String, Object>> publish(String json) {
        return rest.post().uri("/api/publish").contentType(MediaType.APPLICATION_JSON).body(json).retrieve()
                .toEntity(MAP);
    }

    private static String eventJson(String eventId, String deviceId, int battery, String timestamp) {
        return "{\"eventId\":\"" + eventId + "\",\"deviceId\":\"" + deviceId + "\",\"latitude\":47.1,"
                + "\"longitude\":9.5,\"batteryLevel\":" + battery + ",\"timestamp\":\"" + timestamp + "\"}";
    }

    private DeviceEventDocument stored(String deviceId) {
        return mongoTemplate.findById(deviceId, DeviceEventDocument.class);
    }

    @Test
    @Order(1)
    @DisplayName("1. a published event travels through Kinesis and arrives in MongoDB as a new device document")
    void publishedEvent_arrivesInMongo() {
        ResponseEntity<Map<String, Object>> answer = publish(eventJson("flow-e1", DEVICE, 90, "2026-12-20T10:00:00Z"));

        assertThat(answer.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(answer.getBody()).containsKeys("shardId", "sequenceNumber");

        await().atMost(KCL_STARTUP).pollInterval(Duration.ofSeconds(2)).untilAsserted(() -> {
            DeviceEventDocument document = stored(DEVICE);
            assertThat(document).isNotNull();
            assertThat(document.getEventId()).isEqualTo("flow-e1");
            assertThat(document.getBatteryLevel()).isEqualTo(90);
            assertThat(document.getShardId()).isEqualTo("shardId-000000000000");
            assertThat(document.getSequenceNumber()).isNotBlank();
            assertThat(document.getCreatedAt()).isNotNull();
        });
    }

    @Test
    @Order(2)
    @DisplayName("2. a newer event of the same device UPDATES the document (created_at kept, updated_at moved)")
    void newerEvent_updatesTheDocument() {
        DeviceEventDocument before = stored(DEVICE);

        publish(eventJson("flow-e2", DEVICE, 80, "2026-12-20T11:00:00Z"));

        await().atMost(NORMAL).pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
            DeviceEventDocument after = stored(DEVICE);
            assertThat(after.getEventId()).isEqualTo("flow-e2");
            assertThat(after.getBatteryLevel()).isEqualTo(80);
            assertThat(after.getCreatedAt()).isEqualTo(before.getCreatedAt());
            assertThat(after.getUpdatedAt()).isAfter(before.getUpdatedAt());
        });
        assertThat(mongoTemplate.count(new org.springframework.data.mongodb.core.query.Query(),
                DeviceEventDocument.class)).as("still one document per device").isEqualTo(1);
    }

    @Test
    @Order(3)
    @DisplayName("3. an OLD event does not overwrite the newer state")
    void oldEvent_isIgnored() {
        publish(eventJson("flow-e0", DEVICE, 10, "2026-12-20T09:00:00Z"));
        // Kinesis keeps the order inside the shard. When the event of the OTHER device is stored, the old event before
        // it has been processed as well, so the check below really looks at the result of processing it.
        publish(eventJson("flow-x1", OTHER_DEVICE, 55, "2026-12-20T11:30:00Z"));

        await().atMost(NORMAL).pollInterval(Duration.ofSeconds(1)).untilAsserted(
                () -> assertThat(stored(OTHER_DEVICE)).isNotNull());

        DeviceEventDocument document = stored(DEVICE);
        assertThat(document.getEventId()).isEqualTo("flow-e2");
        assertThat(document.getBatteryLevel()).isEqualTo(80);
    }

    @Test
    @Order(4)
    @DisplayName("4. a record that is not valid JSON is parked in failed_records, the consumer keeps running")
    void invalidRecord_goesToFailedRecords() {
        ResponseEntity<Map<String, Object>> answer = rest.post().uri("/api/publish/raw?partitionKey=bad")
                .contentType(MediaType.TEXT_PLAIN).body("{\"this is\": not valid json").retrieve().toEntity(MAP);
        assertThat(answer.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        await().atMost(NORMAL).pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
            assertThat(mongoTemplate.findAll(FailedRecordDocument.class)).hasSize(1).first().satisfies(failed -> {
                assertThat(failed.getRawPayload()).isEqualTo("{\"this is\": not valid json");
                assertThat(failed.getReason()).isNotBlank();
                assertThat(failed.getId()).startsWith("shardId-000000000000:");
            });
        });

        publish(eventJson("flow-e3", DEVICE, 70, "2026-12-20T12:00:00Z"));
        await().atMost(NORMAL).pollInterval(Duration.ofSeconds(1)).untilAsserted(
                () -> assertThat(stored(DEVICE).getBatteryLevel()).isEqualTo(70));
    }

    @Test
    @Order(5)
    @DisplayName("5. the REST API shows what the consumer stored")
    void restApi_showsStoredData() {
        Map<String, Object> stats = rest.get().uri("/api/stats").retrieve().body(MAP);
        assertThat(stats).containsEntry("storedEvents", 2).containsEntry("failedRecords", 1);

        List<Map<String, Object>> devices = rest.get().uri("/api/devices/" + DEVICE + "/events").retrieve()
                .body(LIST_OF_MAPS);
        assertThat(devices).hasSize(1);
        assertThat(devices.get(0)).containsEntry("deviceId", DEVICE).containsEntry("batteryLevel", 70);

        Map<String, Object> health = rest.get().uri("/actuator/health").retrieve().body(MAP);
        assertThat(health).containsEntry("status", "UP");
    }
}
