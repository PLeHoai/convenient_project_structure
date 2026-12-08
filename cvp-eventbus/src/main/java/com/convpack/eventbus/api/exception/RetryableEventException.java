package com.convpack.eventbus.api.exception;

import java.time.Duration;
import java.util.Optional;

/**
 * Signals a transient processing failure (e.g. downstream timeout, temporary lock contention)
 * where the broker should negatively acknowledge ({@code nack}) and redeliver the event.
 */
public class RetryableEventException extends EventBusException {

    private final Duration retryDelay;

    public RetryableEventException(String message) {
        this(message, null, null);
    }

    public RetryableEventException(String message, Throwable cause) {
        this(message, cause, null);
    }

    public RetryableEventException(String message, Throwable cause, Duration retryDelay) {
        super(message, cause);
        this.retryDelay = retryDelay;
    }

    /**
     * Optional explicit backoff delay to hint to the broker before redelivering this event.
     *
     * @return requested retry delay if specified
     */
    public Optional<Duration> retryDelay() {
        return Optional.ofNullable(retryDelay);
    }
}
