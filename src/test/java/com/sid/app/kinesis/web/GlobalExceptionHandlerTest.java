package com.sid.app.kinesis.web;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

@DisplayName("GlobalExceptionHandler")
class GlobalExceptionHandlerTest {

    private final GlobalExceptionHandler handler = new GlobalExceptionHandler();

    @Test
    @DisplayName("an unexpected exception becomes a 500 with a generic message")
    void handleUnexpected_returns500WithGenericMessage() {
        ResponseEntity<Map<String, String>> response = handler
                .handleUnexpected(new IllegalStateException("secret detail"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
        assertThat(response.getBody()).containsEntry("error", "Internal error, see the service log for details");
    }

    @Test
    @DisplayName("the answer never contains the message of the exception (no stack trace or internals for the caller)")
    void handleUnexpected_hidesExceptionDetails() {
        ResponseEntity<Map<String, String>> response = handler.handleUnexpected(new RuntimeException("password=abc"));

        assertThat(String.valueOf(response.getBody())).doesNotContain("password=abc");
    }
}
