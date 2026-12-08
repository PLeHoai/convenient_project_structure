package com.convpack.eventbus.api.exception;

/**
 * Signals a permanent failure (e.g. business invariant violation, malformed payload, poison pill)
 * that cannot succeed on retry.
 *
 * <p>Durable consumers must terminate ({@code term}) the delivery and route the event to the
 * configured Dead-Letter Queue (DLQ) rather than retrying indefinitely.
 */
public class NonRetryableEventException extends EventBusException {

    public NonRetryableEventException(String message) {
        super(message);
    }

    public NonRetryableEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
