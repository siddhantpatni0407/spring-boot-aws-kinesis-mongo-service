package com.sid.app.kinesis.consumer;

import static com.sid.app.kinesis.constants.AppConstants.Config.ENABLED;
import static com.sid.app.kinesis.constants.AppConstants.Config.KINESIS_PREFIX;
import static com.sid.app.kinesis.constants.AppConstants.Config.TRUE;
import static com.sid.app.kinesis.constants.AppConstants.Kinesis.GRACEFUL_SHUTDOWN_SECONDS;
import static com.sid.app.kinesis.constants.AppConstants.Kinesis.SCHEDULER_THREAD_NAME;
import static com.sid.app.kinesis.constants.AppConstants.Kinesis.STREAM_ACTIVE_ATTEMPTS;
import static com.sid.app.kinesis.constants.AppConstants.Kinesis.STREAM_ACTIVE_PAUSE_MS;
import static com.sid.app.kinesis.constants.AppConstants.Kinesis.STREAM_CHECK_ATTEMPTS;
import static com.sid.app.kinesis.constants.AppConstants.Kinesis.STREAM_CHECK_PAUSE_MS;
import static com.sid.app.kinesis.constants.AppConstants.Kinesis.UNKNOWN_HOST;

import java.net.InetAddress;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.sid.app.kinesis.config.KinesisProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.cloudwatch.CloudWatchAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.kinesis.KinesisAsyncClient;
import software.amazon.awssdk.services.kinesis.model.CreateStreamRequest;
import software.amazon.awssdk.services.kinesis.model.DescribeStreamSummaryRequest;
import software.amazon.awssdk.services.kinesis.model.ResourceNotFoundException;
import software.amazon.awssdk.services.kinesis.model.StreamStatus;
import software.amazon.kinesis.common.ConfigsBuilder;
import software.amazon.kinesis.common.InitialPositionInStream;
import software.amazon.kinesis.common.InitialPositionInStreamExtended;
import software.amazon.kinesis.coordinator.CoordinatorConfig;
import software.amazon.kinesis.coordinator.CoordinatorConfig.ClientVersionConfig;
import software.amazon.kinesis.coordinator.Scheduler;
import software.amazon.kinesis.metrics.MetricsConfig;
import software.amazon.kinesis.metrics.MetricsLevel;
import software.amazon.kinesis.retrieval.RetrievalConfig;
import software.amazon.kinesis.retrieval.polling.PollingConfig;

/**
 * Starts and stops the KCL {@link Scheduler}. This is the single place where the consumer is wired.
 *
 * <p>The Scheduler is KCL's engine. Once started (on its own thread) it keeps running and:
 * <ol>
 *   <li>creates the DynamoDB lease table if it does not exist,
 *   <li>discovers the shards of the stream,
 *   <li>takes leases for the shards it should own (shared fairly between all running instances),
 *   <li>for each owned shard creates a {@link DeviceEventRecordProcessor} and feeds it records,
 *   <li>renews leases, and hands shards over when instances join or leave.
 * </ol>
 *
 * <p>{@link SmartLifecycle} makes Spring call {@link #start()} after all beans (including MongoDB and the
 * Liquibase migration) are ready, and {@link #stop()} on shutdown so KCL can checkpoint and release its
 * leases cleanly.
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = KINESIS_PREFIX, name = ENABLED, havingValue = TRUE)
public class KinesisConsumerLifecycle implements SmartLifecycle {

    private final KinesisProperties props;
    private final KinesisAsyncClient kinesisClient;
    private final DynamoDbAsyncClient dynamoClient;
    private final CloudWatchAsyncClient cloudWatchClient;
    private final DeviceEventRecordProcessorFactory processorFactory;

    private volatile Scheduler scheduler;
    private volatile boolean running;

    @Override
    public void start() {
        log.info("Starting the Kinesis consumer for stream '{}'", props.streamName());
        if (props.createStreamIfMissing()) {
            ensureStreamExists();
        }

        // The worker id must be unique per running instance. It is written into the lease table so you
        // can see which instance owns which shard.
        String workerId = hostName() + ":" + UUID.randomUUID();

        // ConfigsBuilder creates sensible defaults for all KCL sub-configurations.
        // 2nd argument (applicationName) = name of the DynamoDB lease table.
        ConfigsBuilder configsBuilder = new ConfigsBuilder(
                props.streamName(),
                props.applicationName(),
                kinesisClient,
                dynamoClient,
                cloudWatchClient,
                workerId,
                processorFactory);

        // Compatibility mode keeps the lease table layout simple.
        // It matters during rolling upgrades from KCL 2.x and keeps LocalStack happy.
        CoordinatorConfig coordinatorConfig = configsBuilder.coordinatorConfig()
                .clientVersionConfig(ClientVersionConfig.CLIENT_VERSION_CONFIG_COMPATIBLE_WITH_2X);

        MetricsConfig metricsConfig = configsBuilder.metricsConfig();
        if (!props.metricsEnabled()) {
            metricsConfig.metricsLevel(MetricsLevel.NONE);
            log.debug("KCL metrics to CloudWatch are disabled");
        }

        scheduler = new Scheduler(
                configsBuilder.checkpointConfig(),
                coordinatorConfig,
                configsBuilder.leaseManagementConfig(),
                configsBuilder.lifecycleConfig(),
                metricsConfig,
                configsBuilder.processorConfig(),
                buildRetrievalConfig(configsBuilder));

        // Scheduler implements Runnable and blocks until shutdown, so it needs its own thread.
        Thread thread = new Thread(scheduler, SCHEDULER_THREAD_NAME);
        thread.setDaemon(true);
        thread.start();
        running = true;
        log.info("KCL started: stream={} leaseTable={} worker={} mode={}",
                props.streamName(), props.applicationName(), workerId,
                props.enhancedFanOut() ? "enhanced-fan-out" : "polling");
    }

    /**
     * How KCL reads records:
     * <ul>
     *   <li><b>Polling</b>: KCL calls GetRecords in a loop. All consumers of a shard share 2 MB/s.
     *   <li><b>Enhanced Fan-Out</b>: AWS pushes records over HTTP/2, each consumer gets its own 2 MB/s
     *       per shard. This is the usual choice in AWS. LocalStack cannot do it.
     * </ul>
     */
    private RetrievalConfig buildRetrievalConfig(ConfigsBuilder configsBuilder) {
        RetrievalConfig retrievalConfig = configsBuilder.retrievalConfig();

        // Only used when there is no checkpoint yet. After the first checkpoint KCL always resumes from it.
        retrievalConfig.initialPositionInStreamExtended(InitialPositionInStreamExtended.newInitialPosition(
                InitialPositionInStream.valueOf(props.initialPosition())));
        log.info("Start position when no checkpoint exists: {}", props.initialPosition());

        if (!props.enhancedFanOut()) {
            retrievalConfig.retrievalSpecificConfig(new PollingConfig(props.streamName(), kinesisClient));
        }
        return retrievalConfig;
    }

    @Override
    public void stop() {
        if (scheduler == null) {
            return;
        }
        log.info("Stopping KCL: checkpointing and releasing the leases ...");
        try {
            // Graceful: calls shutdownRequested() on every processor, then releases the leases so other
            // instances can pick the shards up immediately instead of waiting for the lease to expire.
            scheduler.startGracefulShutdown().get(GRACEFUL_SHUTDOWN_SECONDS, TimeUnit.SECONDS);
            log.info("KCL stopped cleanly");
        } catch (Exception e) {
            log.warn("Graceful KCL shutdown did not finish cleanly", e);
        } finally {
            running = false;
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /**
     * Local convenience: create the stream when missing so "docker compose up" works with no manual
     * AWS CLI step. Retries because LocalStack may need a few seconds to accept requests.
     */
    private void ensureStreamExists() {
        for (int attempt = 1; attempt <= STREAM_CHECK_ATTEMPTS; attempt++) {
            try {
                if (streamExists()) {
                    log.info("Kinesis stream '{}' already exists", props.streamName());
                } else {
                    log.info("Kinesis stream '{}' not found, creating it with {} shard(s)",
                            props.streamName(), props.shardCount());
                    kinesisClient.createStream(CreateStreamRequest.builder()
                            .streamName(props.streamName())
                            .shardCount(props.shardCount())
                            .build())
                            .get();
                }
                waitUntilActive();
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for the Kinesis stream", e);
            } catch (Exception e) {
                log.warn("Kinesis is not ready yet (attempt {}/{}): {}",
                        attempt, STREAM_CHECK_ATTEMPTS, e.getMessage());
                pause(STREAM_CHECK_PAUSE_MS);
            }
        }
        log.error("Kinesis stream '{}' is not available, check that LocalStack/AWS is reachable at {}",
                props.streamName(), props.hasCustomEndpoint() ? props.endpoint() : "AWS");
        throw new IllegalStateException("Kinesis stream " + props.streamName() + " is not available");
    }

    private boolean streamExists() throws InterruptedException, ExecutionException {
        try {
            kinesisClient.describeStreamSummary(
                    DescribeStreamSummaryRequest.builder().streamName(props.streamName()).build()).get();
            return true;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof ResourceNotFoundException) {
                return false;
            }
            throw e;
        }
    }

    private void waitUntilActive() throws InterruptedException, ExecutionException {
        for (int i = 0; i < STREAM_ACTIVE_ATTEMPTS; i++) {
            StreamStatus status = kinesisClient.describeStreamSummary(
                    DescribeStreamSummaryRequest.builder().streamName(props.streamName()).build())
                    .get()
                    .streamDescriptionSummary()
                    .streamStatus();
            if (status == StreamStatus.ACTIVE) {
                log.info("Kinesis stream '{}' is ACTIVE", props.streamName());
                return;
            }
            log.debug("Kinesis stream '{}' status is {}, waiting", props.streamName(), status);
            pause(STREAM_ACTIVE_PAUSE_MS);
        }
        throw new IllegalStateException("Stream did not become ACTIVE in time");
    }

    private void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private String hostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            log.debug("Could not resolve the host name, using 'unknown-host'", e);
            return UNKNOWN_HOST;
        }
    }
}
