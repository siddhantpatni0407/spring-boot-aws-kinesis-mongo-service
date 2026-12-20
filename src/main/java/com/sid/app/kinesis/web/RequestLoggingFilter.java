package com.sid.app.kinesis.web;

import static com.sid.app.kinesis.constants.AppConstants.Api.ACTUATOR_PREFIX;
import static com.sid.app.kinesis.constants.AppConstants.Logging.HEADER_REQUEST_ID;
import static com.sid.app.kinesis.constants.AppConstants.Logging.MDC_REQUEST_ID;
import static com.sid.app.kinesis.constants.AppConstants.Logging.REQUEST_ID_LENGTH;

import java.io.IOException;
import java.util.UUID;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Logs one line per HTTP request (method, path, status, duration) and gives every request a short id.
 *
 * <p>The id is put into the logging context (MDC key "requestId", printed as {@code req=...} in every log line)
 * and returned to the caller in the {@code X-Request-Id} response header. That lets you find all log lines
 * of one call, even when it logged several lines.
 *
 * <p>Health checks (/actuator) are logged at DEBUG so they do not flood the log.
 */
@Slf4j
@Component
public class RequestLoggingFilter extends OncePerRequestFilter {

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String requestId = UUID.randomUUID().toString().substring(0, REQUEST_ID_LENGTH);
        MDC.put(MDC_REQUEST_ID, requestId);
        response.setHeader(HEADER_REQUEST_ID, requestId);
        long start = System.currentTimeMillis();
        try {
            chain.doFilter(request, response);
        } finally {
            long durationMs = System.currentTimeMillis() - start;
            if (request.getRequestURI().startsWith(ACTUATOR_PREFIX)) {
                log.debug("{} {} -> {} ({} ms)", request.getMethod(), request.getRequestURI(),
                        response.getStatus(), durationMs);
            } else {
                log.info("{} {} -> {} ({} ms)", request.getMethod(), request.getRequestURI(),
                        response.getStatus(), durationMs);
            }
            MDC.remove(MDC_REQUEST_ID);
        }
    }
}
