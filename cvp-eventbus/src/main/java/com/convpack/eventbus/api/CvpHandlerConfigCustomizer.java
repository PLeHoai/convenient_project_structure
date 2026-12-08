package com.convpack.eventbus.api;

/**
 * Broker-specific configuration customizer that merges common {@code cvp-eventbus} constraints
 * (such as {@link CvpEventBusSubject}, durability, concurrency, and DLQ routing) with native
 * broker consumer configuration.
 *
 * <p>Each broker module provides a Lombok {@code @Builder}-annotated implementation
 * (for example, {@code NatsHandlerConfigCustomizer}, {@code KafkaHandlerConfigCustomizer},
 * {@code ConsoleHandlerConfigCustomizer}) whose {@link #apply()} method validates the combined
 * settings, converts {@link CvpEventBusSubject} into the broker's native destination, and returns
 * an immutable {@link HandlerConfig}.
 *
 * @param <C> broker-specific {@link HandlerConfig} subtype
 */
@FunctionalInterface
public interface CvpHandlerConfigCustomizer<C extends HandlerConfig> {

    /**
     * Validates and materializes the broker-specific {@link HandlerConfig}.
     *
     * @return immutable, validated handler configuration
     */
    C apply();
}
