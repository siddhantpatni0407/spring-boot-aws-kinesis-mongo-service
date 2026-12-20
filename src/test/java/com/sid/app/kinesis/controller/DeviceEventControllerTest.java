package com.sid.app.kinesis.controller;

import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_1;
import static com.sid.app.kinesis.testsupport.TestEvents.MAPPER;
import static com.sid.app.kinesis.testsupport.TestEvents.T1;
import static com.sid.app.kinesis.testsupport.TestEvents.event;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;

import com.sid.app.kinesis.model.DeviceEvent;
import com.sid.app.kinesis.model.DeviceEventDocument;
import com.sid.app.kinesis.model.FailedRecordDocument;
import com.sid.app.kinesis.producer.DeviceEventProducer;
import com.sid.app.kinesis.repository.DeviceEventRepository;
import com.sid.app.kinesis.repository.FailedRecordRepository;
import com.sid.app.kinesis.web.GlobalExceptionHandler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.http.MediaType;
import org.springframework.http.converter.StringHttpMessageConverter;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import software.amazon.awssdk.services.kinesis.model.PutRecordResponse;

/**
 * The REST layer alone: real HTTP handling (MockMvc), real JSON, but the repositories and the Kinesis producer are
 * mocks. The same endpoints with a real MongoDB are tested in DeviceEventApiIT.
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("DeviceEventController (REST API)")
class DeviceEventControllerTest {

    @Mock
    private DeviceEventRepository eventRepository;

    @Mock
    private FailedRecordRepository failedRecordRepository;

    @Mock
    private ObjectProvider<DeviceEventProducer> producerProvider;

    @Mock
    private DeviceEventProducer producer;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        DeviceEventController controller = new DeviceEventController(eventRepository, failedRecordRepository,
                producerProvider);
        mockMvc = MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new GlobalExceptionHandler())
                .setMessageConverters(new StringHttpMessageConverter(), new JacksonJsonHttpMessageConverter(MAPPER))
                .build();
    }

    private static PutRecordResponse kinesisAnswer() {
        return PutRecordResponse.builder().shardId("shardId-000000000000").sequenceNumber("4966").build();
    }

    private static DeviceEventDocument storedDevice(String deviceId, int battery) {
        return DeviceEventDocument.from(event("e-" + deviceId, deviceId, battery, T1), "shardId-000000000000", "1");
    }

    @Nested
    @DisplayName("POST /api/publish")
    class Publish {

        @Test
        @DisplayName("sends the event to Kinesis and answers 202 with shard and sequence number")
        void publish_validEvent_answers202() throws Exception {
            when(producerProvider.getIfAvailable()).thenReturn(producer);
            when(producer.publish(any(DeviceEvent.class))).thenReturn(kinesisAnswer());

            mockMvc.perform(post("/api/publish").contentType(MediaType.APPLICATION_JSON)
                    .content("{\"deviceId\":\"TAG-1001\",\"latitude\":47.1,\"longitude\":9.5,\"batteryLevel\":87}"))
                    .andExpect(status().isAccepted())
                    .andExpect(jsonPath("$.shardId").value("shardId-000000000000"))
                    .andExpect(jsonPath("$.sequenceNumber").value("4966"))
                    .andExpect(jsonPath("$.message").isNotEmpty());

            ArgumentCaptor<DeviceEvent> sent = ArgumentCaptor.forClass(DeviceEvent.class);
            verify(producer).publish(sent.capture());
            assertThat(sent.getValue().deviceId()).isEqualTo(DEVICE_1);
            assertThat(sent.getValue().batteryLevel()).isEqualTo(87);
        }

        @Test
        @DisplayName("a missing deviceId is answered with 400 and nothing is sent")
        void publish_missingDeviceId_answers400() throws Exception {
            when(producerProvider.getIfAvailable()).thenReturn(producer);

            mockMvc.perform(post("/api/publish").contentType(MediaType.APPLICATION_JSON)
                    .content("{\"latitude\":47.1}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.error").value("deviceId is required"));

            verifyNoInteractions(producer);
        }

        @Test
        @DisplayName("a blank deviceId is answered with 400")
        void publish_blankDeviceId_answers400() throws Exception {
            when(producerProvider.getIfAvailable()).thenReturn(producer);

            mockMvc.perform(post("/api/publish").contentType(MediaType.APPLICATION_JSON)
                    .content("{\"deviceId\":\"   \"}"))
                    .andExpect(status().isBadRequest());
        }

        @Test
        @DisplayName("is answered with 503 when Kinesis is switched off")
        void publish_kinesisDisabled_answers503() throws Exception {
            when(producerProvider.getIfAvailable()).thenReturn(null);

            mockMvc.perform(post("/api/publish").contentType(MediaType.APPLICATION_JSON)
                    .content("{\"deviceId\":\"TAG-1001\"}"))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.error").value("Kinesis is disabled (KINESIS_ENABLED=false)"));
        }

        @Test
        @DisplayName("a body that is not JSON is answered with 400")
        void publish_malformedJson_answers400() throws Exception {
            mockMvc.perform(post("/api/publish").contentType(MediaType.APPLICATION_JSON).content("{bad json"))
                    .andExpect(status().isBadRequest());

            verifyNoInteractions(producer);
        }

        @Test
        @DisplayName("a failing producer becomes a 500 with a generic message (no internal details)")
        void publish_producerFails_answers500WithoutDetails() throws Exception {
            when(producerProvider.getIfAvailable()).thenReturn(producer);
            when(producer.publish(any(DeviceEvent.class))).thenThrow(new IllegalStateException("kinesis is down"));

            String body = mockMvc.perform(post("/api/publish").contentType(MediaType.APPLICATION_JSON)
                    .content("{\"deviceId\":\"TAG-1001\"}"))
                    .andExpect(status().isInternalServerError())
                    .andExpect(jsonPath("$.error").value("Internal error, see the service log for details"))
                    .andReturn().getResponse().getContentAsString();

            assertThat(body).doesNotContain("kinesis is down");
        }
    }

    @Nested
    @DisplayName("POST /api/publish/raw")
    class PublishRaw {

        @Test
        @DisplayName("sends the text as it is, with the given partition key")
        void publishRaw_usesGivenPartitionKey() throws Exception {
            when(producerProvider.getIfAvailable()).thenReturn(producer);
            when(producer.putRaw("bad", "this is not json")).thenReturn(kinesisAnswer());

            mockMvc.perform(post("/api/publish/raw").param("partitionKey", "bad")
                    .contentType(MediaType.TEXT_PLAIN).content("this is not json"))
                    .andExpect(status().isAccepted())
                    .andExpect(jsonPath("$.shardId").value("shardId-000000000000"));

            verify(producer).putRaw("bad", "this is not json");
        }

        @Test
        @DisplayName("uses the default partition key raw-key when none is given")
        void publishRaw_defaultPartitionKey() throws Exception {
            when(producerProvider.getIfAvailable()).thenReturn(producer);
            when(producer.putRaw(eq("raw-key"), any())).thenReturn(kinesisAnswer());

            mockMvc.perform(post("/api/publish/raw").contentType(MediaType.TEXT_PLAIN).content("x"))
                    .andExpect(status().isAccepted());

            verify(producer).putRaw("raw-key", "x");
        }

        @Test
        @DisplayName("is answered with 503 when Kinesis is switched off")
        void publishRaw_kinesisDisabled_answers503() throws Exception {
            when(producerProvider.getIfAvailable()).thenReturn(null);

            mockMvc.perform(post("/api/publish/raw").contentType(MediaType.TEXT_PLAIN).content("x"))
                    .andExpect(status().isServiceUnavailable());
        }
    }

    @Nested
    @DisplayName("GET /api/events and /api/devices/{id}/events")
    class ReadEvents {

        @Test
        @DisplayName("lists the stored devices as JSON, with the audit timestamps in camelCase")
        void events_returnsStoredDevices() throws Exception {
            DeviceEventDocument document = storedDevice(DEVICE_1, 90);
            document.touch(T1);
            when(eventRepository.findAll(any(Pageable.class))).thenReturn(new PageImpl<>(List.of(document)));

            mockMvc.perform(get("/api/events"))
                    .andExpect(status().isOk())
                    .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                    .andExpect(jsonPath("$.length()").value(1))
                    .andExpect(jsonPath("$[0].id").value(DEVICE_1))
                    .andExpect(jsonPath("$[0].deviceId").value(DEVICE_1))
                    .andExpect(jsonPath("$[0].eventId").value("e-" + DEVICE_1))
                    .andExpect(jsonPath("$[0].batteryLevel").value(90))
                    .andExpect(jsonPath("$[0].createdAt").value("2026-12-20T10:00:00Z"))
                    .andExpect(jsonPath("$[0].updatedAt").value("2026-12-20T10:00:00Z"));
        }

        @Test
        @DisplayName("sorts by receivedAt, newest first, 20 entries by default")
        void events_defaultPaging() throws Exception {
            when(eventRepository.findAll(any(Pageable.class))).thenReturn(new PageImpl<>(List.of()));

            mockMvc.perform(get("/api/events")).andExpect(status().isOk());

            ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
            verify(eventRepository).findAll(pageable.capture());
            assertThat(pageable.getValue()).isEqualTo(
                    PageRequest.of(0, 20, Sort.by(Sort.Direction.DESC, "receivedAt")));
        }

        @ParameterizedTest(name = "limit={0} is corrected to {1}")
        @CsvSource({"1, 1", "50, 50", "200, 200", "0, 1", "-5, 1", "201, 200", "100000, 200"})
        @DisplayName("limit is kept between 1 and 200")
        void events_limitIsClamped(int requested, int expected) throws Exception {
            when(eventRepository.findAll(any(Pageable.class))).thenReturn(new PageImpl<>(List.of()));

            mockMvc.perform(get("/api/events").param("limit", String.valueOf(requested)))
                    .andExpect(status().isOk());

            ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
            verify(eventRepository).findAll(pageable.capture());
            assertThat(pageable.getValue().getPageSize()).isEqualTo(expected);
        }

        @Test
        @DisplayName("a limit that is not a number is answered with 400")
        void events_limitNotANumber_answers400() throws Exception {
            mockMvc.perform(get("/api/events").param("limit", "many")).andExpect(status().isBadRequest());

            verifyNoInteractions(eventRepository);
        }

        @Test
        @DisplayName("returns the stored state of one device")
        void deviceEvents_returnsDevice() throws Exception {
            when(eventRepository.findByDeviceIdOrderByEventTimestampDesc(eq(DEVICE_1), any(Pageable.class)))
                    .thenReturn(List.of(storedDevice(DEVICE_1, 90)));

            mockMvc.perform(get("/api/devices/{id}/events", DEVICE_1))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.length()").value(1))
                    .andExpect(jsonPath("$[0].deviceId").value(DEVICE_1));
        }

        @Test
        @DisplayName("an unknown device gives an empty list, not an error")
        void deviceEvents_unknownDevice_emptyList() throws Exception {
            when(eventRepository.findByDeviceIdOrderByEventTimestampDesc(eq("TAG-UNKNOWN"), any(Pageable.class)))
                    .thenReturn(List.of());

            mockMvc.perform(get("/api/devices/{id}/events", "TAG-UNKNOWN"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.length()").value(0));
        }

        @Test
        @DisplayName("the limit of the device query is clamped too")
        void deviceEvents_limitIsClamped() throws Exception {
            when(eventRepository.findByDeviceIdOrderByEventTimestampDesc(eq(DEVICE_1), any(Pageable.class)))
                    .thenReturn(List.of());

            mockMvc.perform(get("/api/devices/{id}/events", DEVICE_1).param("limit", "999"))
                    .andExpect(status().isOk());

            ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
            verify(eventRepository).findByDeviceIdOrderByEventTimestampDesc(eq(DEVICE_1), pageable.capture());
            assertThat(pageable.getValue().getPageSize()).isEqualTo(200);
        }
    }

    @Nested
    @DisplayName("GET /api/failed and /api/stats")
    class FailedAndStats {

        @Test
        @DisplayName("lists the failed records")
        void failed_returnsDeadLetters() throws Exception {
            when(failedRecordRepository.findAll()).thenReturn(
                    List.of(new FailedRecordDocument("shard-1", "77", "{bad", "Unrecognized token")));

            mockMvc.perform(get("/api/failed"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[0].id").value("shard-1:77"))
                    .andExpect(jsonPath("$[0].rawPayload").value("{bad"))
                    .andExpect(jsonPath("$[0].reason").value("Unrecognized token"));
        }

        @Test
        @DisplayName("stats shows the number of stored devices and of failed records")
        void stats_returnsBothCounters() throws Exception {
            when(eventRepository.count()).thenReturn(3L);
            when(failedRecordRepository.count()).thenReturn(1L);

            mockMvc.perform(get("/api/stats"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.storedEvents").value(3))
                    .andExpect(jsonPath("$.failedRecords").value(1));
        }
    }

    @Nested
    @DisplayName("wrong requests")
    class WrongRequests {

        @Test
        @DisplayName("an unknown URL is answered with 404")
        void unknownUrl_answers404() throws Exception {
            mockMvc.perform(get("/api/does-not-exist")).andExpect(status().isNotFound());
        }

        @Test
        @DisplayName("a wrong HTTP method is answered with 405")
        void wrongMethod_answers405() throws Exception {
            mockMvc.perform(post("/api/stats")).andExpect(status().isMethodNotAllowed());
        }
    }
}
