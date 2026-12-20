package com.sid.app.kinesis.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayName("KinesisProperties")
class KinesisPropertiesTest {

    private static KinesisProperties properties(String endpoint, String accessKey, String secretKey) {
        return new KinesisProperties(true, "demo-stream", "demo-app", "eu-west-1", endpoint, accessKey, secretKey,
                true, 1, "TRIM_HORIZON", false, false, 3);
    }

    @Test
    @DisplayName("hasCustomEndpoint is true when an endpoint (LocalStack) is set")
    void hasCustomEndpoint_withEndpoint_true() {
        assertThat(properties("http://localhost:4566", null, null).hasCustomEndpoint()).isTrue();
    }

    @ParameterizedTest(name = "endpoint [{0}] is no custom endpoint")
    @NullAndEmptySource
    @ValueSource(strings = {"   "})
    @DisplayName("hasCustomEndpoint is false for a missing or blank endpoint (real AWS)")
    void hasCustomEndpoint_missing_false(String endpoint) {
        assertThat(properties(endpoint, null, null).hasCustomEndpoint()).isFalse();
    }

    @ParameterizedTest(name = "accessKey=[{0}] secretKey=[{1}] -> static credentials: {2}")
    @CsvSource(value = {
            "AKIA123, SECRET123, true",
            "AKIA123, '', false",
            "'', SECRET123, false",
            "'', '', false",
            "'   ', SECRET123, false"
    })
    @DisplayName("hasStaticCredentials needs BOTH keys")
    void hasStaticCredentials_needsBothKeys(String accessKey, String secretKey, boolean expected) {
        assertThat(properties("", accessKey, secretKey).hasStaticCredentials()).isEqualTo(expected);
    }

    @Test
    @DisplayName("hasStaticCredentials is false when the keys are null")
    void hasStaticCredentials_nullKeys_false() {
        assertThat(properties("", null, null).hasStaticCredentials()).isFalse();
    }

    @Test
    @DisplayName("toString never prints the secret key or the access key")
    void toString_hidesCredentials() {
        String text = properties("http://localhost:4566", "AKIA123", "SECRET123").toString();

        assertThat(text).doesNotContain("SECRET123").doesNotContain("AKIA123");
        assertThat(text).contains("stream=demo-stream", "credentials=static", "endpoint=http://localhost:4566");
    }

    @Test
    @DisplayName("toString says 'default' when the standard AWS credential chain is used")
    void toString_withoutKeys_saysDefaultCredentials() {
        assertThat(properties("", null, null).toString()).contains("credentials=default");
    }
}
