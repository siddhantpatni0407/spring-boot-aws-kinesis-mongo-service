package com.sid.app.kinesis.util;

import static com.sid.app.kinesis.constants.AppConstants.Logging.MASKED_CREDENTIALS;
import static com.sid.app.kinesis.constants.AppConstants.Logging.MAX_PAYLOAD_LENGTH;

import java.util.regex.Pattern;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

/**
 * Helpers that make values safe to write to the log. Never log passwords or access keys.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class LogMasker {

    /** Matches the "user:password@" part of a connection URI. */
    private static final Pattern URI_CREDENTIALS = Pattern.compile("(?<=//)[^/@]+@");

    /** mongodb://admin:secret@host:27017/db becomes mongodb://***@host:27017/db */
    public static String maskUri(String uri) {
        if (uri == null) {
            return null;
        }
        return URI_CREDENTIALS.matcher(uri).replaceFirst(MASKED_CREDENTIALS);
    }

    /** Shortens a (possibly huge or unwanted) payload so one bad record cannot flood the log. */
    public static String truncate(String payload) {
        if (payload == null || payload.length() <= MAX_PAYLOAD_LENGTH) {
            return payload;
        }
        return payload.substring(0, MAX_PAYLOAD_LENGTH) + "... (" + payload.length() + " chars)";
    }
}
