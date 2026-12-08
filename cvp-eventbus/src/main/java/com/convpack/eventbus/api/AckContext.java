package com.convpack.eventbus.api;

import java.time.Duration;

/**
 * Explicit acknowledgment handle passed to durable event handlers.
 *
 * <p>Implementations must be thread-safe and idempotent so invoking a terminal operation
 * ({@link #ack()}, {@link #nack()}, {@link #term()}) more than once is safely ignored after
 * the first transition.
 */
public interface AckContext {

    /**
     * Positively acknowledges the event, marking it as successfully processed.
     */
    void ack();

    /**
     * Negatively acknowledges the event, requesting immediate redelivery by the broker.
     */
    void nack();

    /**
     * Negatively acknowledges the event, requesting redelivery after the given backoff delay.
     *
     * @param delay non-negative backoff duration before redelivery
     */
    void nack(Duration delay);

    /**
     * Extends the broker's acknowledgment deadline for long-running event processing.
     */
    void inProgress();

    /**
     * Permanently terminates processing for this event (poison pill) so the broker will not redeliver it.
     */
    void term();

    /**
     * Permanently terminates processing for this event with a diagnostic reason.
     *
     * @param reason human-readable termination reason
     */
    default void term(String reason) {
        term();
    }

    /**
     * Returns whether a terminal acknowledgment decision ({@code ack}, {@code nack}, or {@code term})
     * has already been issued.
     *
     * @return {@code true} if finalized
     */
    boolean isAcknowledged();
}
