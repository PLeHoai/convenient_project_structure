package com.convpack.eventbus.v2.api.exception;

/**
 * Signals serialization or deserialization failure for CloudEvents or domain payloads.
 * Extends {@link CvpNonRetryableEventException} so malformed wire bytes are treated as poison pills.
 */
public class CvpEventSerializationException extends CvpNonRetryableEventException {

    public CvpEventSerializationException(String message) {
        super(message);
    }

    public CvpEventSerializationException(String message, Throwable cause) {
        super(message, cause);
    }
}
