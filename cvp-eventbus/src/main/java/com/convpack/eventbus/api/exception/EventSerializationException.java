package com.convpack.eventbus.api.exception;

/**
 * Raised when a CloudEvent envelope or domain payload cannot be serialized or deserialized.
 *
 * <p>Extends {@link NonRetryableEventException} so corrupt wire payloads are treated as
 * poison pills (terminated and routed to DLQ) instead of looping forever.
 */
public class EventSerializationException extends NonRetryableEventException {

    public EventSerializationException(String message) {
        super(message);
    }

    public EventSerializationException(String message, Throwable cause) {
        super(message, cause);
    }
}
