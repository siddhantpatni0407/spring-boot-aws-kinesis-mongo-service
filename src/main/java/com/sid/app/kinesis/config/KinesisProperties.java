package com.sid.app.kinesis.config;

import static com.sid.app.kinesis.constants.AppConstants.Config.KINESIS_PREFIX;

import org.jetbrains.annotations.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Typed view of the {@code demo.kinesis.*} block in {@code application.yml}.
 *
 * <p>Every value can be overridden with an environment variable, see the placeholders in the yml.
 */
@ConfigurationProperties(prefix = KINESIS_PREFIX)
public record KinesisProperties(
        boolean enabled,
        String streamName,
        String applicationName,
        String region,
        String endpoint,
        String accessKey,
        String secretKey,
        boolean createStreamIfMissing,
        int shardCount,
        String initialPosition,
        boolean enhancedFanOut,
        boolean metricsEnabled,
        int maxDbRetries) {

    /**
     * True when we talk to LocalStack (or any custom endpoint) instead of real AWS.
     */
    public boolean hasCustomEndpoint() {
        return endpoint != null && !endpoint.isBlank();
    }

    public boolean hasStaticCredentials() {
        return accessKey != null && !accessKey.isBlank() && secretKey != null && !secretKey.isBlank();
    }

    /**
     * The generated toString() would print the secret key, so it is replaced by a safe version.
     */
    @Override
    public @NotNull String toString() {
        return "KinesisProperties[stream=" + streamName
                + ", applicationName=" + applicationName
                + ", region=" + region
                + ", endpoint=" + endpoint
                + ", credentials=" + (hasStaticCredentials() ? "static" : "default")
                + ", initialPosition=" + initialPosition
                + ", enhancedFanOut=" + enhancedFanOut + "]";
    }
}
