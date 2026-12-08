package com.convpack.eventbus.api;

import java.util.Optional;

/**
 * Immutable, validated broker handler configuration produced by a
 * {@link CvpHandlerConfigCustomizer#apply()} call.
 *
 * <p>Each broker module provides its own implementation (for example,
 * {@code NatsHandlerConfig}, {@code KafkaHandlerConfig}, {@code ConsoleHandlerConfig})
 * combining common {@code cvp-eventbus} constraints with broker-native settings.
 */
public interface HandlerConfig {

    /**
     * Returns the broker type this configuration targets.
     *
     * @return broker handler type
     */
    CvpEventHandlerDefinition.HandlerType handlerType();

    /**
     * Returns the logical subject subscribed by this handler.
     *
     * @return logical event bus subject
     */
    CvpEventBusSubject subject();

    /**
     * Returns the broker-native destination resolved from {@link #subject()}
     * (e.g., NATS subject, Kafka topic, or Console channel).
     *
     * @return resolved broker destination string
     */
    String resolvedDestination();

    /**
     * Indicates whether this handler uses durable, at-least-once delivery semantics.
     *
     * @return {@code true} for durable consumers, {@code false} for fire-and-forget
     */
    boolean durable();

    /**
     * Number of concurrent handler worker instances/loops to run.
     *
     * @return positive concurrency level
     */
    int concurrency();

    /**
     * Optional Dead-Letter Queue logical subject for poison-pill routing.
     *
     * @return optional DLQ subject
     */
    Optional<CvpEventBusSubject> dlqSubject();
}
