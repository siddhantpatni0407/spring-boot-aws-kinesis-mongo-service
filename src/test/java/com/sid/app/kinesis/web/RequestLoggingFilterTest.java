package com.sid.app.kinesis.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;

import jakarta.servlet.ServletException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

@DisplayName("RequestLoggingFilter")
class RequestLoggingFilterTest {

    private final RequestLoggingFilter filter = new RequestLoggingFilter();
    private final MockHttpServletResponse response = new MockHttpServletResponse();

    @AfterEach
    void clearMdc() {
        MDC.clear();
    }

    @Test
    @DisplayName("every response carries a short X-Request-Id")
    void doFilter_addsRequestIdHeader() throws Exception {
        filter.doFilter(new MockHttpServletRequest("GET", "/api/stats"), response, (req, res) -> {
        });

        assertThat(response.getHeader("X-Request-Id")).isNotBlank().hasSize(8);
    }

    @Test
    @DisplayName("every request gets a different id")
    void doFilter_idsDiffer() throws Exception {
        MockHttpServletResponse other = new MockHttpServletResponse();

        filter.doFilter(new MockHttpServletRequest("GET", "/api/stats"), response, (req, res) -> {
        });
        filter.doFilter(new MockHttpServletRequest("GET", "/api/stats"), other, (req, res) -> {
        });

        assertThat(response.getHeader("X-Request-Id")).isNotEqualTo(other.getHeader("X-Request-Id"));
    }

    @Test
    @DisplayName("the id is in the logging context while the request runs, and is removed afterwards")
    void doFilter_setsMdcDuringRequestAndClearsAfter() throws Exception {
        List<String> idSeenInside = new ArrayList<>();

        filter.doFilter(new MockHttpServletRequest("GET", "/api/stats"), response,
                (req, res) -> idSeenInside.add(MDC.get("requestId")));

        assertThat(idSeenInside).containsExactly(response.getHeader("X-Request-Id"));
        assertThat(MDC.get("requestId")).isNull();
    }

    @Test
    @DisplayName("the logging context is cleaned even when the request fails")
    void doFilter_chainThrows_stillClearsMdc() {
        assertThatThrownBy(() -> filter.doFilter(new MockHttpServletRequest("POST", "/api/publish"), response,
                (req, res) -> {
                    throw new ServletException("boom");
                })).isInstanceOf(ServletException.class);

        assertThat(MDC.get("requestId")).isNull();
    }

    @Test
    @DisplayName("health checks are handled like any other request")
    void doFilter_actuatorPath_works() throws Exception {
        filter.doFilter(new MockHttpServletRequest("GET", "/actuator/health"), response, (req, res) -> {
        });

        assertThat(response.getHeader("X-Request-Id")).isNotBlank();
        assertThat(MDC.get("requestId")).isNull();
    }
}
