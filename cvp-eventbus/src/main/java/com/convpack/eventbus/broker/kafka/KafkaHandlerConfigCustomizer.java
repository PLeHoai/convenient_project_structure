package com.convpack.eventbus.broker.kafka;

import com.convpack.eventbus.api.CvpEventBusSubject;
import com.convpack.eventbus.api.CvpHandlerConfigCustomizer;
import lombok.Builder;
import lombok.Getter;
import lombok.Singular;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Lombok {@code @Builder}-powered Kafka handler configuration customizer implementing
 * {@link CvpHandlerConfigCustomizer}.
 *
 * <p>Translates {@link CvpEventBusSubject} into a validated Kafka topic via
 * {@link KafkaSubjectMapper} and merges {@code cvp-eventbus} constraints with Kafka consumer settings.
 */
@Getter
@Builder(toBuilder = true)
public final class KafkaHandlerConfigCustomizer implements CvpHandlerConfigCustomizer<KafkaHandlerConfig> {

    private static final Duration DEFAULT_POLL_TIMEOUT = Duration.ofMillis(500);

    /** Logical event bus subject converted to a Kafka topic name. */
    private final CvpEventBusSubject subject;

    /** Optional logical Dead-Letter Topic subject. */
    private final CvpEventBusSubject dlqSubject;

    /** Enables durable manual-offset commit semantics (defaults to {@code true} for Kafka). */
    @Builder.Default
    private final boolean durable = true;

    /** Kafka consumer {@code group.id} (required when {@code durable == true}). */
    private final String groupId;

    /** Kafka {@code auto.offset.reset} setting ({@code earliest} or {@code latest}). */
    @Builder.Default
    private final String autoOffsetReset = "earliest";

    /** Number of concurrent consumer loops. */
    @Builder.Default
    private final int concurrency = 1;

    /** Partition count hint for topic provisioning. */
    @Builder.Default
    private final int partitions = 1;

    /** Maximum records returned per {@code poll()}. */
    @Builder.Default
    private final int maxPollRecords = 500;

    /** Consumer {@code poll()} timeout. */
    @Builder.Default
    private final Duration pollTimeout = DEFAULT_POLL_TIMEOUT;

    /** Additional native Kafka consumer properties (e.g. {@code max.poll.interval.ms}). */
    @Singular("consumerProperty")
    private final Map<String, Object> consumerProperties;

    @Override
    public KafkaHandlerConfig apply() {
        Objects.requireNonNull(subject, "KafkaHandlerConfigCustomizer.subject must not be null");
        String topic = KafkaSubjectMapper.toKafkaTopic(subject);
        if (dlqSubject != null) {
            KafkaSubjectMapper.toKafkaTopic(dlqSubject);
        }
        return new KafkaHandlerConfig(
                subject,
                topic,
                durable,
                concurrency,
                partitions,
                Optional.ofNullable(dlqSubject),
                groupId != null ? groupId.trim() : null,
                autoOffsetReset != null ? autoOffsetReset.trim() : "earliest",
                maxPollRecords > 0 ? maxPollRecords : 500,
                pollTimeout != null ? pollTimeout : DEFAULT_POLL_TIMEOUT,
                consumerProperties != null ? Map.copyOf(consumerProperties) : Map.of()
        );
    }
}
