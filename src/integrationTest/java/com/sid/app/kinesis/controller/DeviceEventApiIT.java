package com.sid.app.kinesis.controller;

import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_1;
import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_2;
import static com.sid.app.kinesis.testsupport.TestEvents.T0;
import static com.sid.app.kinesis.testsupport.TestEvents.T1;
import static com.sid.app.kinesis.testsupport.TestEvents.T2;
import static org.hamcrest.Matchers.hasLength;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;

import com.sid.app.kinesis.model.DeviceEventDocument;
import com.sid.app.kinesis.model.FailedRecordDocument;
import com.sid.app.kinesis.repository.TimestampedMongoWriter;
import com.sid.app.kinesis.support.MongoIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

/**
 * Every endpoint with the whole application (filters, JSON, error handling) on top of a real MongoDB. The data is put
 * into MongoDB directly, so these tests do not depend on Kinesis.
 */
@DisplayName("REST API (real MongoDB)")
class DeviceEventApiIT extends MongoIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private TimestampedMongoWriter writer;

    @BeforeEach
    void seed() {
        writer.upsertAll(List.of(
                device(DEVICE_1, "e1", 90, T1, Instant.parse("2026-12-20T10:00:01Z")),
                device(DEVICE_2, "e2", 70, T2, Instant.parse("2026-12-20T11:00:01Z")),
                device("TAG-1003", "e3", 50, T0, Instant.parse("2026-12-20T09:00:01Z"))), DeviceEventDocument.class);
        writer.upsert(new FailedRecordDocument("shardId-000000000000", "55", "{bad", "Unrecognized token"),
                FailedRecordDocument.class);
    }

    private static DeviceEventDocument device(String deviceId, String eventId, int battery, Instant eventTime,
            Instant receivedAt) {
        return DeviceEventDocument.builder().id(deviceId).eventId(eventId).deviceId(deviceId).type("GEOLOCATION")
                .batteryLevel(battery).eventTimestamp(eventTime).receivedAt(receivedAt).shardId("shardId-000000000000")
                .sequenceNumber("1").build();
    }

    @Test
    @DisplayName("GET /api/events lists the devices, most recently received first")
    void events_newestFirst() throws Exception {
        mockMvc.perform(get("/api/events"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(3))
                .andExpect(jsonPath("$[0].deviceId").value(DEVICE_2))
                .andExpect(jsonPath("$[1].deviceId").value(DEVICE_1))
                .andExpect(jsonPath("$[2].deviceId").value("TAG-1003"));
    }

    @Test
    @DisplayName("GET /api/events returns the audit timestamps and the event id")
    void events_containAuditFields() throws Exception {
        mockMvc.perform(get("/api/events").param("limit", "1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].id").value(DEVICE_2))
                .andExpect(jsonPath("$[0].eventId").value("e2"))
                .andExpect(jsonPath("$[0].createdAt").isNotEmpty())
                .andExpect(jsonPath("$[0].updatedAt").isNotEmpty())
                .andExpect(jsonPath("$[0].eventTimestamp").value("2026-12-20T11:00:00Z"));
    }

    @Test
    @DisplayName("GET /api/events?limit=2 returns only two")
    void events_limit() throws Exception {
        mockMvc.perform(get("/api/events").param("limit", "2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2));
    }

    @Test
    @DisplayName("GET /api/devices/{id}/events returns the state of that device only")
    void deviceEvents_oneDevice() throws Exception {
        mockMvc.perform(get("/api/devices/{id}/events", DEVICE_1))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].deviceId").value(DEVICE_1))
                .andExpect(jsonPath("$[0].batteryLevel").value(90));
    }

    @Test
    @DisplayName("GET /api/devices/{id}/events of an unknown device is an empty list")
    void deviceEvents_unknownDevice() throws Exception {
        mockMvc.perform(get("/api/devices/{id}/events", "TAG-UNKNOWN"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    @DisplayName("GET /api/failed lists the dead letters with payload and reason")
    void failed_listsDeadLetters() throws Exception {
        mockMvc.perform(get("/api/failed"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].id").value("shardId-000000000000:55"))
                .andExpect(jsonPath("$[0].rawPayload").value("{bad"))
                .andExpect(jsonPath("$[0].reason").value("Unrecognized token"));
    }

    @Test
    @DisplayName("GET /api/stats counts the documents of both collections")
    void stats_countsDocuments() throws Exception {
        mockMvc.perform(get("/api/stats"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.storedEvents").value(3))
                .andExpect(jsonPath("$.failedRecords").value(1));
    }

    @Test
    @DisplayName("POST /api/publish is answered with 503 when Kinesis is switched off")
    void publish_kinesisDisabled() throws Exception {
        mockMvc.perform(post("/api/publish").contentType(MediaType.APPLICATION_JSON)
                .content("{\"deviceId\":\"TAG-1001\"}"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("Kinesis is disabled (KINESIS_ENABLED=false)"));
    }

    @Test
    @DisplayName("POST /api/publish with a body that is not JSON is answered with 400")
    void publish_malformedBody() throws Exception {
        mockMvc.perform(post("/api/publish").contentType(MediaType.APPLICATION_JSON).content("{bad"))
                .andExpect(status().isBadRequest());
    }

    @Test
    @DisplayName("GET /actuator/health is UP while MongoDB is reachable")
    void health_isUp() throws Exception {
        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }

    @Test
    @DisplayName("every response has an 8 character X-Request-Id header")
    void requestIdHeader() throws Exception {
        mockMvc.perform(get("/api/stats"))
                .andExpect(header().string("X-Request-Id", hasLength(8)));
    }

    @Test
    @DisplayName("an unknown URL is answered with 404 and a wrong method with 405")
    void wrongRequests() throws Exception {
        mockMvc.perform(get("/api/does-not-exist")).andExpect(status().isNotFound());
        mockMvc.perform(post("/api/stats")).andExpect(status().isMethodNotAllowed());
    }
}
