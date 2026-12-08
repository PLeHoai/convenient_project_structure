package com.convpack.eventbus.broker.kafka;

import com.convpack.eventbus.api.CvpEventBusSubject;
import com.convpack.eventbus.api.CvpEventHandlerDefinition;
import com.convpack.eventbus.api.HandlerConfig;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable Apache Kafka handler configuration produced by {@link KafkaHandlerConfigCustomizer#apply()}.
 *
 * <p>Designed as the forward-compatible contract for the Phase 2 Kafka client module,
 * ensuring consuming services can model Kafka consumer configs with the exact same
 * {@code CvpHandlerConfigCustomizer} and {@code CvpEventBusSubject} idioms as NATS.
 *
 * @param subject             logical event bus subject
 * @param resolvedDestination validated Kafka topic name
 * @param durable             {@code true} for consumer-group manual offset commits
 * @param concurrency         number of concurrent consumer poll loops
 * @param partitions          expected partition hint
 * @param dlqSubject          optional Dead-Letter Topic logical subject
 * @param groupId             Kafka consumer {@code group.id}
 * @param autoOffsetReset     Kafka {@code auto.offset.reset} policy ({@code earliest} or {@code latest})
 * @param maxPollRecords      maximum records per {@code poll()} invocation
 * @param pollTimeout         Kafka consumer poll timeout
 * @param consumerProperties  unmodifiable map of additional native Kafka consumer properties
 */
public record KafkaHandlerConfig(
        CvpEventBusSubject subject,
        String resolvedDestination,
        boolean durable,
        int concurrency,
        int partitions,
        Optional<CvpEventBusSubject> dlqSubject,
        String groupId,
        String autoOffsetReset,
        int maxPollRecords,
        Duration pollTimeout,
        Map<String, Object> consumerProperties
) implements HandlerConfig {

    public KafkaHandlerConfig {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(resolvedDestination, "resolvedDestination must not be null");
        Objects.requireNonNull(dlqSubject, "dlqSubject must not be null");
        Objects.requireNonNull(pollTimeout, "pollTimeout must not be null");
        consumerProperties = consumerProperties != null ? Map.copyOf(consumerProperties) : Map.of();
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1");
        }
        if (partitions < 1) {
            throw new IllegalArgumentException("partitions must be >= 1");
        }
        if (durable && (groupId == null || groupId.isBlank())) {
            throw new IllegalArgumentException("groupId is required for durable Kafka handlers");
        }
    }

    @Override
    public CvpEventHandlerDefinition.HandlerType handlerType() {
        return CvpEventHandlerDefinition.HandlerType.KAFKA;
    }

    /**
     * Optional resolved Kafka Dead-Letter Topic name.
     */
    public Optional<String> resolvedDlqTopic() {
        return dlqSubject.map(KafkaSubjectMapper::toKafkaTopic);
    }
}
