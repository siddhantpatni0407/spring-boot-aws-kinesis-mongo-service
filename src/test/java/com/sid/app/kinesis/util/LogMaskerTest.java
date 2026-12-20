package com.sid.app.kinesis.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("LogMasker")
class LogMaskerTest {

    @Test
    @DisplayName("maskUri hides user and password of a connection URL")
    void maskUri_withCredentials_hidesThem() {
        String masked = LogMasker.maskUri("mongodb://admin:secret@localhost:27017/device_details_db");

        assertThat(masked).isEqualTo("mongodb://***@localhost:27017/device_details_db");
        assertThat(masked).doesNotContain("secret").doesNotContain("admin");
    }

    @Test
    @DisplayName("maskUri leaves a URL without credentials unchanged")
    void maskUri_withoutCredentials_unchanged() {
        String uri = "mongodb://localhost:27018/device_details_db";

        assertThat(LogMasker.maskUri(uri)).isEqualTo(uri);
    }

    @Test
    @DisplayName("maskUri accepts null")
    void maskUri_null_returnsNull() {
        assertThat(LogMasker.maskUri(null)).isNull();
    }

    @Test
    @DisplayName("truncate keeps a short payload as it is")
    void truncate_shortPayload_unchanged() {
        assertThat(LogMasker.truncate("{\"a\":1}")).isEqualTo("{\"a\":1}");
    }

    @Test
    @DisplayName("truncate keeps a payload of exactly the maximum length")
    void truncate_exactlyMaxLength_unchanged() {
        String payload = "x".repeat(200);

        assertThat(LogMasker.truncate(payload)).isEqualTo(payload);
    }

    @Test
    @DisplayName("truncate cuts a long payload and tells how long it was")
    void truncate_longPayload_isCutAndShowsLength() {
        String payload = "y".repeat(500);

        String result = LogMasker.truncate(payload);

        assertThat(result).startsWith("y".repeat(200)).endsWith("... (500 chars)");
        assertThat(result.length()).isLessThan(payload.length());
    }

    @Test
    @DisplayName("truncate accepts null")
    void truncate_null_returnsNull() {
        assertThat(LogMasker.truncate(null)).isNull();
    }
}
