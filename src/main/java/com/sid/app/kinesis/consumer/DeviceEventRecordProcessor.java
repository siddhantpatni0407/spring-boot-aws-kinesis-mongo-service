package com.sid.app.kinesis.consumer;

import static com.sid.app.kinesis.constants.AppConstants.Logging.MDC_SHARD_ID;

import com.sid.app.kinesis.service.DeviceEventService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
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
import software.amazon.kinesis.processor.ShardRecordProcessor;

/**
 * KCL calls this class. <b>One instance exists per shard</b> that this application instance owns,
 * and KCL calls it from a single thread at a time, so no locking is needed inside.
 *
 * <p>The KCL lifecycle (in the order it happens):
 * <pre>
 *   initialize()          once, when this instance gets the lease of the shard
 *   processRecords()      again and again, with batches of records
 *   shutdownRequested()   application is stopping gracefully
 *   leaseLost()           another instance took the shard (or lease renewal failed)
 *   shardEnded()          the shard was split/merged and has no more records
 * </pre>
 *
 * <p>Every log line written while a shard is processed carries {@code shard=<id>} (MDC key "shardId").
 */
@Slf4j
@RequiredArgsConstructor
public class DeviceEventRecordProcessor implements ShardRecordProcessor {

    private final DeviceEventService service;
    private String shardId;

    @Override
    public void initialize(InitializationInput input) {
        this.shardId = input.shardId();
        MDC.put(MDC_SHARD_ID, shardId);
        try {
            log.info("Lease acquired, now processing shard {} starting at {}", shardId, input.extendedSequenceNumber());
        } finally {
            MDC.remove(MDC_SHARD_ID);
        }
    }

    /**
     * The heart of the consumer.
     *
     * <p>Order of operations matters:
     * <ol>
     *   <li>process (store in MongoDB)
     *   <li>checkpoint, <b>only after</b> the data is safely stored
     * </ol>
     * Checkpointing first would risk losing data: if we crashed after the checkpoint but before the
     * save, KCL would resume <i>after</i> the unsaved records.
     */
    @Override
    public void processRecords(ProcessRecordsInput input) {
        MDC.put(MDC_SHARD_ID, shardId);
        try {
            if (input.records().isEmpty()) {
                // KCL also calls us with empty batches (idle shard). Nothing to do.
                log.trace("Empty batch from shard {}", shardId);
                return;
            }
            log.info("Received {} record(s) from shard {} (behind latest by {} ms)",
                    input.records().size(), shardId, input.millisBehindLatest());

            boolean stored = service.processBatch(shardId, input.records());

            if (stored) {
                // Demo simplification: checkpoint after EVERY batch.
                // Production code usually checkpoints every N seconds to reduce DynamoDB writes,
                // accepting that up to N seconds of records can be re-delivered after a crash.
                checkpoint(input.checkpointer());
            } else {
                // Not checkpointing means a crash/restart will re-deliver this batch (safe, writes are idempotent).
                // LIMITATION: if a LATER batch succeeds, its checkpoint also covers this failed one.
                // A real service would alert, stop the shard, or push the batch to a retry queue here.
                log.error("Batch from shard {} was NOT stored, checkpoint skipped", shardId);
            }
        } catch (RuntimeException e) {
            // Never let an exception escape: KCL would log it and skip the batch.
            log.error("Unexpected error while processing shard {}", shardId, e);
        } finally {
            MDC.remove(MDC_SHARD_ID);
        }
    }

    /** Another instance now owns the shard. Do not checkpoint here, we no longer have the lease. */
    @Override
    public void leaseLost(LeaseLostInput input) {
        MDC.put(MDC_SHARD_ID, shardId);
        try {
            log.warn("Lease lost for shard {}, another instance takes over", shardId);
        } finally {
            MDC.remove(MDC_SHARD_ID);
        }
    }

    /**
     * The shard is closed (resharding). We MUST checkpoint here, otherwise KCL never starts
     * processing the child shards.
     */
    @Override
    public void shardEnded(ShardEndedInput input) {
        MDC.put(MDC_SHARD_ID, shardId);
        try {
            log.info("Shard {} ended, writing the final checkpoint", shardId);
            input.checkpointer().checkpoint();
        } catch (ShutdownException | InvalidStateException e) {
            log.error("Final checkpoint failed for shard {}", shardId, e);
        } finally {
            MDC.remove(MDC_SHARD_ID);
        }
    }

    /** Application is shutting down (SIGTERM, scale-down, deployment). Save progress. */
    @Override
    public void shutdownRequested(ShutdownRequestedInput input) {
        MDC.put(MDC_SHARD_ID, shardId);
        try {
            log.info("Shutdown requested for shard {}, writing a checkpoint", shardId);
            input.checkpointer().checkpoint();
        } catch (ShutdownException | InvalidStateException e) {
            log.error("Checkpoint on shutdown failed for shard {}", shardId, e);
        } finally {
            MDC.remove(MDC_SHARD_ID);
        }
    }

    /** Saves "I have processed everything up to the last record of the current batch". */
    private void checkpoint(RecordProcessorCheckpointer checkpointer) {
        try {
            checkpointer.checkpoint();
            log.debug("Checkpoint saved for shard {}", shardId);
        } catch (ThrottlingException | KinesisClientLibDependencyException e) {
            // DynamoDB is busy. Skipping is fine: the next successful checkpoint covers these records.
            log.warn("Checkpoint skipped for shard {}: {}", shardId, e.getMessage());
        } catch (ShutdownException e) {
            // We lost the lease meanwhile; the new owner will resume from the previous checkpoint.
            log.warn("Checkpoint ignored for shard {}, the lease is already lost", shardId);
        } catch (InvalidStateException e) {
            // Problem with the DynamoDB lease table (missing table, permissions, ...).
            log.error("Cannot write checkpoint for shard {}, check the DynamoDB lease table", shardId, e);
        }
    }
}
