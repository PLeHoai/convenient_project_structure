package com.convpack.eventbus.v2.api;

/**
 * Supported message broker backends for {@code cvp-eventbus-v2}.
 *
 * <p>Each broker module registers dedicated durable and non-durable
 * {@link EventConsumerManager} implementations that strictly filter handlers
 * matching their {@link CvpBrokerType}.
 */
public enum CvpBrokerType {
    /** NATS.io (Core NATS for non-durable; NATS JetStream for durable). */
    NATS,
    /** Apache Kafka (reserved for future broker module). */
    KAFKA,
    /** RabbitMQ / AMQP 0-9-1 (reserved for future broker module). */
    RABBITMQ
}
