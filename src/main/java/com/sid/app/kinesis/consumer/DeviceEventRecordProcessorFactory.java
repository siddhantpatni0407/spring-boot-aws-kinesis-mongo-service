package com.sid.app.kinesis.consumer;

import static com.sid.app.kinesis.constants.AppConstants.Config.ENABLED;
import static com.sid.app.kinesis.constants.AppConstants.Config.KINESIS_PREFIX;
import static com.sid.app.kinesis.constants.AppConstants.Config.TRUE;

import com.sid.app.kinesis.service.DeviceEventService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import software.amazon.kinesis.processor.ShardRecordProcessor;
import software.amazon.kinesis.processor.ShardRecordProcessorFactory;

/**
 * KCL needs one processor <i>per shard</i>, so instead of a single bean we give it a factory.
 * KCL calls {@link #shardRecordProcessor()} whenever this instance acquires a new shard.
 *
 * <p>The processors are plain objects (not Spring beans), but they share the Spring-managed
 * {@link DeviceEventService}.
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = KINESIS_PREFIX, name = ENABLED, havingValue = TRUE)
public class DeviceEventRecordProcessorFactory implements ShardRecordProcessorFactory {

    private final DeviceEventService service;

    @Override
    public ShardRecordProcessor shardRecordProcessor() {
        log.debug("KCL asked for a new record processor (one per shard)");
        return new DeviceEventRecordProcessor(service);
    }
}
