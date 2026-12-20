package com.sid.app.kinesis.config;

import static com.sid.app.kinesis.constants.AppConstants.Config.ENABLED;
import static com.sid.app.kinesis.constants.AppConstants.Config.KINESIS_PREFIX;
import static com.sid.app.kinesis.constants.AppConstants.Config.TRUE;
import static com.sid.app.kinesis.constants.AppConstants.Kinesis.LOCAL_DUMMY_ACCESS_KEY;
import static com.sid.app.kinesis.constants.AppConstants.Kinesis.LOCAL_DUMMY_SECRET_KEY;
import static com.sid.app.kinesis.constants.AppConstants.Kinesis.SYSTEM_PROPERTY_CBOR;
import static com.sid.app.kinesis.constants.AppConstants.Kinesis.SYSTEM_PROPERTY_CBOR_OFF;

import java.net.URI;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.client.builder.AwsClientBuilder;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.cloudwatch.CloudWatchAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.kinesis.KinesisAsyncClient;
import software.amazon.kinesis.common.KinesisClientUtil;

/**
 * Creates the three AWS clients that KCL needs. KCL talks to three AWS services:
 * <ul>
 *   <li><b>Kinesis</b>: read the records of the stream.
 *   <li><b>DynamoDB</b>: store the "lease table" (which instance owns which shard) and the
 *       checkpoints (how far each shard has been processed).
 *   <li><b>CloudWatch</b>: optional, KCL publishes its own metrics (lag, records processed).
 * </ul>
 *
 * <p>All three are the <i>async</i> variants because KCL is built on them.
 *
 * <p>Local vs real AWS is decided only by {@code demo.kinesis.endpoint}: when it is set (LocalStack)
 * every client is pointed at that URL, otherwise the normal AWS endpoints are used.
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = KINESIS_PREFIX, name = ENABLED, havingValue = TRUE)
public class AwsClientsConfig {

    private final KinesisProperties props;

    @PostConstruct
    void init() {
        if (props.hasCustomEndpoint()) {
            // LocalStack's Kinesis speaks plain JSON. The SDK defaults to CBOR, which fails against it.
            System.setProperty(SYSTEM_PROPERTY_CBOR, SYSTEM_PROPERTY_CBOR_OFF);
            log.info("AWS clients will use custom endpoint {} (LocalStack mode, CBOR disabled)", props.endpoint());
        } else {
            log.info("AWS clients will use the real AWS endpoints in region {}", props.region());
        }
    }

    @Bean
    public KinesisAsyncClient kinesisAsyncClient() {
        log.debug("Creating KinesisAsyncClient");
        // KinesisClientUtil tunes the HTTP client (many concurrent streams, HTTP/2 window sizes).
        // Always create the Kinesis client through it when you use KCL.
        return KinesisClientUtil.createKinesisAsyncClient(configure(KinesisAsyncClient.builder()));
    }

    @Bean
    public DynamoDbAsyncClient dynamoDbAsyncClient() {
        log.debug("Creating DynamoDbAsyncClient");
        return configure(DynamoDbAsyncClient.builder()).build();
    }

    @Bean
    public CloudWatchAsyncClient cloudWatchAsyncClient() {
        log.debug("Creating CloudWatchAsyncClient");
        return configure(CloudWatchAsyncClient.builder()).build();
    }

    /** Applies region, credentials and optional endpoint override to any AWS client builder. */
    private <B extends AwsClientBuilder<B, ?>> B configure(B builder) {
        builder.region(Region.of(props.region())).credentialsProvider(credentialsProvider());
        if (props.hasCustomEndpoint()) {
            builder.endpointOverride(URI.create(props.endpoint()));
        }
        return builder;
    }

    private AwsCredentialsProvider credentialsProvider() {
        if (props.hasStaticCredentials()) {
            log.debug("Using static AWS credentials from configuration");
            return StaticCredentialsProvider.create(
                    AwsBasicCredentials.create(props.accessKey(), props.secretKey()));
        }
        if (props.hasCustomEndpoint()) {
            // LocalStack does not validate credentials, but the SDK insists on having some.
            log.debug("Using dummy credentials for the custom endpoint");
            return StaticCredentialsProvider
                    .create(AwsBasicCredentials.create(LOCAL_DUMMY_ACCESS_KEY, LOCAL_DUMMY_SECRET_KEY));
        }
        // Real AWS: environment variables, ~/.aws/credentials, ECS/EKS role, etc.
        log.debug("Using the default AWS credentials provider chain");
        return DefaultCredentialsProvider.create();
    }
}
