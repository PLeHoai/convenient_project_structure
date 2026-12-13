package com.convpack.eventbus.v2.api.exception;

/**
 * Base runtime exception for all {@code cvp-eventbus-v2} failures.
 */
public class EventBusException extends RuntimeException {

    public EventBusException(String message) {
        super(message);
    }

    public EventBusException(String message, Throwable cause) {
        super(message, cause);
    }
}
