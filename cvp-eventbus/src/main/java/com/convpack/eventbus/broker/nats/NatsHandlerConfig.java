package com.convpack.eventbus.broker.nats;

import com.convpack.eventbus.api.CvpEventBusSubject;
import com.convpack.eventbus.api.CvpEventHandlerDefinition;
import com.convpack.eventbus.api.HandlerConfig;
import io.nats.client.api.ConsumerConfiguration;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable, validated NATS Core &amp; JetStream handler configuration produced by
 * {@link NatsHandlerConfigCustomizer#apply()}.
 *
 * @param subject             logical event bus subject
 * @param resolvedDestination validated NATS subject string
 * @param durable             {@code true} for JetStream durable pull consumer, {@code false} for NATS Core
 * @param concurrency         number of concurrent worker dispatches
 * @param dlqSubject          optional logical Dead-Letter Queue subject
 * @param queueGroup          optional NATS Core load-balancing queue group (ignored when durable)
 * @param streamName          JetStream stream name (required when durable)
 * @param durableName         JetStream durable consumer name (required when durable)
 * @param ackWait             JetStream ack wait timeout
 * @param maxDeliver          maximum delivery attempts before JetStream gives up
 * @param maxAckPending       maximum unacknowledged in-flight messages per consumer
 * @param nakDelay            default backoff delay on {@code RetryableEventException}
 * @param autoProvisionStream whether to auto-create/update the JetStream stream if absent
 * @param consumerConfig      materialized native {@link ConsumerConfiguration} for JetStream (or {@code null} for Core)
 */
public record NatsHandlerConfig(
        CvpEventBusSubject subject,
        String resolvedDestination,
        boolean durable,
        int concurrency,
        Optional<CvpEventBusSubject> dlqSubject,
        String queueGroup,
        String streamName,
        String durableName,
        Duration ackWait,
        long maxDeliver,
        long maxAckPending,
        Duration nakDelay,
        boolean autoProvisionStream,
        ConsumerConfiguration consumerConfig
) implements HandlerConfig {

    public NatsHandlerConfig {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(resolvedDestination, "resolvedDestination must not be null");
        Objects.requireNonNull(dlqSubject, "dlqSubject must not be null");
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1");
        }
        if (durable) {
            if (streamName == null || streamName.isBlank()) {
                throw new IllegalArgumentException("streamName is required for durable NATS JetStream handlers");
            }
            if (durableName == null || durableName.isBlank()) {
                throw new IllegalArgumentException("durableName is required for durable NATS JetStream handlers");
            }
            Objects.requireNonNull(consumerConfig, "consumerConfig is required for durable NATS JetStream handlers");
        }
    }

    @Override
    public CvpEventHandlerDefinition.HandlerType handlerType() {
        return CvpEventHandlerDefinition.HandlerType.NATS;
    }

    /**
     * Optional NATS Core queue group for load-balanced fire-and-forget consumers.
     */
    public Optional<String> queueGroupOptional() {
        return Optional.ofNullable(queueGroup).filter(s -> !s.isBlank());
    }

    /**
     * Optional resolved NATS DLQ destination string.
     */
    public Optional<String> resolvedDlqDestination() {
        return dlqSubject.map(NatsSubjectMapper::toPublishSubject);
    }
}
