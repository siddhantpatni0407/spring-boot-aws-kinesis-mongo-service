package com.sid.app.kinesis.web;

import static com.sid.app.kinesis.constants.AppConstants.Api.JSON_ERROR;
import static com.sid.app.kinesis.constants.AppConstants.Api.MSG_INTERNAL_ERROR;

import java.util.Map;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/**
 * One place that turns exceptions into JSON error responses and writes them to the log.
 * The caller never sees a stack trace, the log always does for real errors.
 *
 * <p>It extends Spring's {@link ResponseEntityExceptionHandler}, which already maps the standard web errors to the
 * right status (404 unknown URL, 405 wrong method, 400 unreadable body, 415 wrong content type, ...).
 * Those are the caller's mistakes, so they are logged as WARN without a stack trace.
 * Everything else is our problem and becomes a 500 logged as ERROR with the stack trace.
 */
@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler extends ResponseEntityExceptionHandler {

    /** Called by the parent class for every standard web error (4xx). */
    @Override
    protected ResponseEntity<Object> handleExceptionInternal(
            Exception ex, Object body, HttpHeaders headers, HttpStatusCode statusCode, WebRequest request) {
        log.warn("Request rejected: status={} reason={}", statusCode.value(), ex.getMessage());
        return super.handleExceptionInternal(ex, body, headers, statusCode, request);
    }

    /** Anything unexpected (Kinesis or MongoDB unreachable, bugs). Our fault, so ERROR with stack trace and 500. */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, String>> handleUnexpected(Exception e) {
        log.error("Unexpected error while handling the request", e);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Map.of(JSON_ERROR, MSG_INTERNAL_ERROR));
    }
}
