package com.convpack.eventbus.v2.api.exception;

/**
 * Base runtime exception for all {@code cvp-eventbus-v2} failures.
 */
public class CvpEventBusException extends RuntimeException {

    public CvpEventBusException(String message) {
        super(message);
    }

    public CvpEventBusException(String message, Throwable cause) {
        super(message, cause);
    }
}
