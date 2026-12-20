package com.sid.app.kinesis.model;

import java.time.Instant;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * The JSON message that travels through the Kinesis stream (the "wire format").
 *
 * <p>Example:
 * <pre>
 * {
 *   "eventId":   "5d1c3f6e-0a53-4c29-9b8e-2f0d2a0b7c11",
 *   "deviceId":  "TAG-1001",
 *   "type":      "GEOLOCATION",
 *   "latitude":  47.1415,
 *   "longitude": 9.5215,
 *   "batteryLevel": 87,
 *   "timestamp": "2026-12-20T10:15:30Z"
 * }
 * </pre>
 *
 * <p>Unknown fields are ignored so producers can add fields without breaking this consumer.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record DeviceEvent(
        String eventId,
        String deviceId,
        String type,
        Double latitude,
        Double longitude,
        Integer batteryLevel,
        Instant timestamp) {
}
