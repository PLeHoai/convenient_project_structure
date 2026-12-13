package com.convpack.eventbus.v2.api.exception;

import java.time.Duration;
import java.util.Optional;

/**
 * Signals a transient processing failure where the broker should negatively acknowledge
 * ({@code nak}) and redeliver the event(s) up to {@code maxDeliver}.
 */
public class RetryableEventException extends EventBusException {

    private final Duration retryDelay;

    public RetryableEventException(String message) {
        this(message, null, null);
    }

    public RetryableEventException(String message, Throwable cause) {
        this(message, cause, null);
    }

    public RetryableEventException(String message, Duration retryDelay) {
        this(message, null, retryDelay);
    }

    public RetryableEventException(String message, Throwable cause, Duration retryDelay) {
        super(message, cause);
        if (retryDelay != null && retryDelay.isNegative()) {
            throw new IllegalArgumentException("retryDelay must not be negative");
        }
        this.retryDelay = retryDelay;
    }

    /**
     * Optional custom delay before broker redelivery.
     */
    public Optional<Duration> retryDelay() {
        return Optional.ofNullable(retryDelay);
    }
}
