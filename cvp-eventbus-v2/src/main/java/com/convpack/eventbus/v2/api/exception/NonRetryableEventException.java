package com.convpack.eventbus.v2.api.exception;

/**
 * Signals a permanent failure (such as a poison pill or business invariant violation)
 * that should NOT be retried; durable consumer managers immediately route affected
 * messages to the DLQ and call {@code term()}.
 */
public class NonRetryableEventException extends EventBusException {

    public NonRetryableEventException(String message) {
        super(message);
    }

    public NonRetryableEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
