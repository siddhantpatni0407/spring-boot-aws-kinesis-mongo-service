package com.sid.app.kinesis.consumer;

import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_1;
import static com.sid.app.kinesis.testsupport.TestEvents.T1;
import static com.sid.app.kinesis.testsupport.TestEvents.event;
import static com.sid.app.kinesis.testsupport.TestEvents.record;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import com.sid.app.kinesis.service.DeviceEventService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.MDC;
import software.amazon.kinesis.exceptions.InvalidStateException;
import software.amazon.kinesis.exceptions.KinesisClientLibDependencyException;
import software.amazon.kinesis.exceptions.ShutdownException;
import software.amazon.kinesis.exceptions.ThrottlingException;
import software.amazon.kinesis.lifecycle.events.InitializationInput;
import software.amazon.kinesis.lifecycle.events.LeaseLostInput;
import software.amazon.kinesis.lifecycle.events.ProcessRecordsInput;
import software.amazon.kinesis.lifecycle.events.ShardEndedInput;
import software.amazon.kinesis.lifecycle.events.ShutdownRequestedInput;
import software.amazon.kinesis.processor.RecordProcessorCheckpointer;
import software.amazon.kinesis.retrieval.KinesisClientRecord;

/**
 * The KCL callbacks. The most important rule: the checkpoint is written ONLY after the batch is stored.
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("DeviceEventRecordProcessor")
class DeviceEventRecordProcessorTest {

    private static final String SHARD = "shardId-000000000000";

    @Mock
    private DeviceEventService service;

    @Mock
    private RecordProcessorCheckpointer checkpointer;

    private DeviceEventRecordProcessor processor;

    @BeforeEach
    void setUp() {
        processor = new DeviceEventRecordProcessor(service);
        processor.initialize(InitializationInput.builder().shardId(SHARD).build());
    }

    @AfterEach
    void clearMdc() {
        MDC.clear();
    }

    private ProcessRecordsInput batchOf(List<KinesisClientRecord> records) {
        return ProcessRecordsInput.builder()
                .records(records)
                .checkpointer(checkpointer)
                .millisBehindLatest(0L)
                .build();
    }

    private List<KinesisClientRecord> oneRecord() {
        return List.of(record(event("e1", DEVICE_1, 90, T1), "1"));
    }

    static Stream<Exception> checkpointFailures() {
        return Stream.of(
                new ThrottlingException("DynamoDB is busy"),
                new KinesisClientLibDependencyException("DynamoDB not reachable", new RuntimeException()),
                new ShutdownException("lease lost"),
                new InvalidStateException("lease table missing"));
    }

    @Test
    @DisplayName("an empty batch (idle shard) does nothing")
    void processRecords_emptyBatch_doesNothing() {
        processor.processRecords(batchOf(new ArrayList<>()));

        verifyNoInteractions(service, checkpointer);
    }

    @Test
    @DisplayName("a stored batch is checkpointed")
    void processRecords_stored_writesCheckpoint() throws Exception {
        List<KinesisClientRecord> records = oneRecord();
        when(service.processBatch(SHARD, records)).thenReturn(true);

        processor.processRecords(batchOf(records));

        verify(checkpointer).checkpoint();
    }

    @Test
    @DisplayName("a batch that could NOT be stored is NOT checkpointed, so it is delivered again")
    void processRecords_notStored_skipsCheckpoint() throws Exception {
        List<KinesisClientRecord> records = oneRecord();
        when(service.processBatch(SHARD, records)).thenReturn(false);

        processor.processRecords(batchOf(records));

        verify(checkpointer, never()).checkpoint();
    }

    @Test
    @DisplayName("an unexpected exception never escapes to KCL and the batch is not checkpointed")
    void processRecords_serviceThrows_swallowedWithoutCheckpoint() throws Exception {
        List<KinesisClientRecord> records = oneRecord();
        when(service.processBatch(SHARD, records)).thenThrow(new IllegalStateException("bug"));

        assertThatCode(() -> processor.processRecords(batchOf(records))).doesNotThrowAnyException();

        verify(checkpointer, never()).checkpoint();
    }

    @ParameterizedTest(name = "[{index}] checkpoint fails with {0}")
    @MethodSource("checkpointFailures")
    @DisplayName("a failing checkpoint is handled and never escapes to KCL")
    void processRecords_checkpointFails_isHandled(Exception failure) throws Exception {
        List<KinesisClientRecord> records = oneRecord();
        when(service.processBatch(SHARD, records)).thenReturn(true);
        doThrow(failure).when(checkpointer).checkpoint();

        assertThatCode(() -> processor.processRecords(batchOf(records))).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("the shard id is in the logging context while a batch is processed, and removed afterwards")
    void processRecords_setsAndClearsShardInMdc() {
        List<KinesisClientRecord> records = oneRecord();
        List<String> shardSeenInService = new ArrayList<>();
        when(service.processBatch(eq(SHARD), any())).thenAnswer(invocation -> {
            shardSeenInService.add(MDC.get("shardId"));
            return true;
        });

        processor.processRecords(batchOf(records));

        assertThat(shardSeenInService).containsExactly(SHARD);
        assertThat(MDC.get("shardId")).isNull();
    }

    @Test
    @DisplayName("losing the lease writes no checkpoint (another instance owns the shard now)")
    void leaseLost_doesNotCheckpoint() throws Exception {
        processor.leaseLost(LeaseLostInput.builder().build());

        verifyNoInteractions(checkpointer, service);
    }

    @Test
    @DisplayName("a shard that ended gets its final checkpoint, otherwise KCL never reads the child shards")
    void shardEnded_writesFinalCheckpoint() throws Exception {
        processor.shardEnded(ShardEndedInput.builder().checkpointer(checkpointer).build());

        verify(checkpointer).checkpoint();
    }

    @Test
    @DisplayName("a failing final checkpoint is handled")
    void shardEnded_checkpointFails_isHandled() throws Exception {
        doThrow(new ShutdownException("lease lost")).when(checkpointer).checkpoint();

        assertThatCode(() -> processor.shardEnded(ShardEndedInput.builder().checkpointer(checkpointer).build()))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("a graceful shutdown saves the progress")
    void shutdownRequested_writesCheckpoint() throws Exception {
        processor.shutdownRequested(ShutdownRequestedInput.builder().checkpointer(checkpointer).build());

        verify(checkpointer).checkpoint();
    }

    @Test
    @DisplayName("a failing checkpoint on shutdown is handled")
    void shutdownRequested_checkpointFails_isHandled() throws Exception {
        doThrow(new InvalidStateException("lease table missing")).when(checkpointer).checkpoint();

        assertThatCode(() -> processor
                .shutdownRequested(ShutdownRequestedInput.builder().checkpointer(checkpointer).build()))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("the factory gives KCL a new processor for every shard")
    void factory_createsNewProcessorPerShard() {
        DeviceEventRecordProcessorFactory factory = new DeviceEventRecordProcessorFactory(service);

        assertThat(factory.shardRecordProcessor()).isInstanceOf(DeviceEventRecordProcessor.class);
        assertThat(factory.shardRecordProcessor()).isNotSameAs(factory.shardRecordProcessor());
    }
}
