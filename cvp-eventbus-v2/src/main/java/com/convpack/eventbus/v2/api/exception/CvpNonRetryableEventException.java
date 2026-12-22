package com.convpack.eventbus.v2.api.exception;

/**
 * Signals a permanent failure (such as a poison pill or business invariant violation)
 * that should NOT be retried; durable consumer managers immediately route affected
 * messages to the DLQ and call {@code term()}.
 */
public class CvpNonRetryableEventException extends CvpEventBusException {

    public CvpNonRetryableEventException(String message) {
        super(message);
    }

    public CvpNonRetryableEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
