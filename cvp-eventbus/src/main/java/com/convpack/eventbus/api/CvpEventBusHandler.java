package com.convpack.eventbus.api;

/**
 * Common registration contract shared by all {@code cvp-eventbus} handler types
 * (raw fire-and-forget, raw durable, typed fire-and-forget, and typed durable).
 *
 * <p>Consuming Spring Boot services expose beans implementing one of the concrete sub-interfaces
 * ({@link CvpEventHandler}, {@link DurableCvpEventHandler}, {@link TypedCvpEventHandler},
 * or {@link DurableTypedCvpEventHandler}); the event bus lifecycle discovers all beans,
 * invokes {@link #getConfigCustomizer()}{@code .apply()}, and binds them to the matching broker.
 */
public interface CvpEventBusHandler {

    /**
     * Returns whether this handler requires durable, at-least-once broker delivery.
     *
     * @return {@code false} by default (fire-and-forget); {@code true} for durable handlers
     */
    default boolean isDurable() {
        return false;
    }

    /**
     * Returns the desired number of concurrent handler worker instances.
     *
     * @return positive concurrency count (default {@code 1})
     */
    default int numberOfInstances() {
        return 1;
    }

    /**
     * Returns the desired logical partition count hint (primarily relevant for partitioned brokers like Kafka).
     *
     * @return positive partition count hint (default {@code 1})
     */
    default int numberOfPartitions() {
        return 1;
    }

    /**
     * Returns the target message broker type (e.g. {@code NATS}, {@code KAFKA}, {@code CONSOLE}).
     *
     * @return broker handler type
     */
    CvpEventHandlerDefinition.HandlerType getHandlerType();

    /**
     * Returns the logical {@link CvpEventBusSubject} handled by this consumer.
     *
     * @return logical subject
     */
    CvpEventBusSubject getSubject();

    /**
     * Returns the broker-specific {@link CvpHandlerConfigCustomizer} (such as
     * {@code NatsHandlerConfigCustomizer}) whose {@link CvpHandlerConfigCustomizer#apply()}
     * produces the final immutable {@link HandlerConfig}.
     *
     * @return handler configuration customizer
     */
    CvpHandlerConfigCustomizer<? extends HandlerConfig> getConfigCustomizer();
}
