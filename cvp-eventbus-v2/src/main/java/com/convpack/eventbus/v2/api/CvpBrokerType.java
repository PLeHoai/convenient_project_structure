package com.convpack.eventbus.v2.api;

/**
 * Supported message broker backends for {@code cvp-eventbus-v2}.
 *
 * <p>Each broker module registers dedicated durable and non-durable
 * {@link EventConsumerManager} implementations that strictly filter handlers
 * matching their {@link CvpBrokerType}.
 */
public enum CvpBrokerType {
    NATS,
    KAFKA,
    RABBITMQ
}
