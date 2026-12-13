package com.convpack.eventbus.v2.api.exception;

/**
 * Signals serialization or deserialization failure for CloudEvents or domain payloads.
 * Extends {@link NonRetryableEventException} so malformed wire bytes are treated as poison pills.
 */
public class EventSerializationException extends NonRetryableEventException {

    public EventSerializationException(String message) {
        super(message);
    }

    public EventSerializationException(String message, Throwable cause) {
        super(message, cause);
    }
}
