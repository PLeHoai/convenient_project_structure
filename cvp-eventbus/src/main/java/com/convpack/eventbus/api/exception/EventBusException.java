package com.convpack.eventbus.api.exception;

/**
 * Base runtime exception for all {@code cvp-eventbus} failures.
 */
public class EventBusException extends RuntimeException {

    public EventBusException(String message) {
        super(message);
    }

    public EventBusException(String message, Throwable cause) {
        super(message, cause);
    }
}
