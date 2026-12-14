package com.convpack.eventbus.v2.broker.nats;

import com.convpack.eventbus.v2.api.CvpBrokerType;
import com.convpack.eventbus.v2.api.CvpEventBusHandlerConfigCustomizer;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.DeliverPolicy;
import io.nats.client.api.PriorityPolicy;
import io.nats.client.api.ReplayPolicy;
import lombok.Builder;
import lombok.Getter;

import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Lombok {@code @Builder}-powered NATS consumer configuration customizer implementing
 * {@link CvpEventBusHandlerConfigCustomizer}.
 *
 * <p>Wraps all configuration properties supported by official {@code io.nats:jnats}
 * {@link ConsumerConfiguration.Builder} alongside {@code cvp-eventbus-v2} runtime loop
 * tuning overrides (such as {@code streamName}, {@code queueGroup}, {@code dlqSubject},
 * {@code nakDelay}, {@code fetchTimeout}, {@code batchWindow}, {@code heartbeatInterval},
 * and {@code consumerRegenBackoff}).
 *
 * <p>Every field is optional ({@code null} means "inherit convention / {@code application.yaml}
 * default"). When building a durable JetStream pull consumer, {@link AckPolicy#Explicit} is
 * always enforced to protect user-finalized ack/nak and {@code maxDeliver -> DLQ} semantics.
 *
 * <p>Example:
 * <pre>{@code
 * @Override
 * public CvpEventBusHandlerConfigCustomizer configCustomizer() {
 *     return CvpNatsHandlerConfigCustomizer.builder()
 *             .streamName("CVP_ORDERS")
 *             .durableName("order-billing-worker")
 *             .deliverPolicy(DeliverPolicy.All)
 *             .ackWait(Duration.ofSeconds(45))
 *             .maxAckPending(2000L)
 *             .backOff(List.of(Duration.ofSeconds(2), Duration.ofSeconds(10), Duration.ofSeconds(30)))
 *             .inactiveThreshold(Duration.ofHours(2))
 *             .numReplicas(3)
 *             .nakDelay(Duration.ofSeconds(3))
 *             .build();
 * }
 * }</pre>
 */
@Getter
@Builder(toBuilder = true)
public final class CvpNatsHandlerConfigCustomizer implements CvpEventBusHandlerConfigCustomizer {

    // -------------------------------------------------------------------------
    // cvp-eventbus-v2 NATS Runtime & Routing Overrides
    // -------------------------------------------------------------------------

    /** Explicit JetStream stream name override (defaults to stream derived from handler subject). */
    private final String streamName;

    /** Explicit Core NATS load-balancing queue group override (applies to non-durable handlers). */
    private final String queueGroup;

    /** Explicit typed Dead-Letter Queue subject override (defaults to {@code <subject>.dlq}). */
    private final CvpEventBusSubject dlqSubject;

    /** Override redelivery delay applied when sending {@code nakWithDelay}. */
    private final Duration nakDelay;

    /** Override pull/poll fetch wait timeout per batch cycle. */
    private final Duration fetchTimeout;

    /** Override micro-batch accumulation window for non-durable Core NATS handlers. */
    private final Duration batchWindow;

    /** Override periodic {@code inProgress()} heartbeat interval while batches execute. */
    private final Duration heartbeatInterval;

    /** Override backoff delay before regenerating an eliminated/disconnected consumer. */
    private final Duration consumerRegenBackoff;

    // -------------------------------------------------------------------------
    // Official jnats ConsumerConfiguration Properties
    // -------------------------------------------------------------------------

    /** Explicit JetStream durable consumer name (partition suffix appended when partitions &gt; 1). */
    private final String durableName;

    /** Optional JetStream consumer name (NATS 2.9+ consumer {@code name} field). */
    private final String consumerName;

    /** Optional human-readable consumer description stored on the NATS server. */
    private final String description;

    /** JetStream delivery policy (defaults to {@link DeliverPolicy#All}). */
    private final DeliverPolicy deliverPolicy;

    /** Starting stream sequence when {@link #deliverPolicy} is {@link DeliverPolicy#ByStartSequence}. */
    private final Long startSequence;

    /** Starting timestamp when {@link #deliverPolicy} is {@link DeliverPolicy#ByStartTime}. */
    private final ZonedDateTime startTime;

    /**
     * JetStream acknowledgment policy. Durable pull consumers managed by
     * {@link NatsDurableEventConsumerManager} strictly require {@link AckPolicy#Explicit}.
     */
    private final AckPolicy ackPolicy;

    /** Duration the server waits for an ACK before redelivering a message. */
    private final Duration ackWait;

    /**
     * Maximum delivery attempts registered on the JetStream consumer.
     * When non-null, overrides {@link com.convpack.eventbus.v2.api.CvpEventHandler#maxDeliver()}.
     */
    private final Integer maxDeliver;

    /** Maximum number of unacknowledged messages allowed in flight on this consumer. */
    private final Long maxAckPending;

    /** Replay timing policy ({@link ReplayPolicy#Instant} or {@link ReplayPolicy#Original}). */
    private final ReplayPolicy replayPolicy;

    /** Optional explicit single filter subject override (ignored when {@link #filterSubjects} is set). */
    private final String filterSubject;

    /** Optional multi-subject filter list supported by NATS 2.10+ JetStream consumers. */
    private final List<String> filterSubjects;

    /** Maximum delivery rate in bits per second (0 or null disables rate limiting). */
    private final Long rateLimit;

    /** Percentage of acknowledgments to sample for server metrics (e.g. {@code "100%"}). */
    private final String sampleFrequency;

    /** Maximum number of concurrent waiting pull requests allowed on the server. */
    private final Long maxPullWaiting;

    /** Maximum number of messages permitted in a single pull batch request. */
    private final Long maxBatch;

    /** Maximum aggregate bytes permitted in a single pull batch request. */
    private final Long maxBytes;

    /** Maximum duration a single pull request may wait on the server before expiring. */
    private final Duration maxExpires;

    /** Duration of inactivity after which JetStream cleans up the consumer. */
    private final Duration inactiveThreshold;

    /** Number of Raft replicas for this consumer's state in a clustered NATS deployment. */
    private final Integer numReplicas;

    /** Forces consumer state into memory ({@code true}) instead of inheriting stream storage. */
    private final Boolean memStorage;

    /** Delivers only message headers without payload bytes when {@code true}. */
    private final Boolean headersOnly;

    /** Custom per-attempt redelivery backoff schedule (overrides single {@link #ackWait} retry timing). */
    private final List<Duration> backOff;

    /** Arbitrary server-side metadata key-value pairs attached to the consumer. */
    private final Map<String, String> metadata;

    /** Pauses message delivery on the server until the given timestamp (NATS 2.11+). */
    private final ZonedDateTime pauseUntil;

    /** Priority group routing policy for pull consumers (NATS 2.11+). */
    private final PriorityPolicy priorityPolicy;

    /** Priority group names enabled on this consumer (required when {@link #priorityPolicy} is set). */
    private final List<String> priorityGroups;

    /** Push-only deliver subject (disallowed on durable pull consumers managed by v2). */
    private final String deliverSubject;

    /** Push-only deliver queue group (disallowed on durable pull consumers managed by v2). */
    private final String deliverGroup;

    /** Server idle heartbeat interval (primarily push consumers). */
    private final Duration idleHeartbeat;

    /**
     * Optional low-level escape hatch invoked after all builder properties are applied to
     * {@link ConsumerConfiguration.Builder}. {@link AckPolicy#Explicit} is still re-enforced
     * afterward for durable pull consumers.
     */
    private final Consumer<ConsumerConfiguration.Builder> nativeConsumerCustomizer;

    @Override
    public CvpBrokerType brokerType() {
        return CvpBrokerType.NATS;
    }

    @Override
    public void validate() {
        requireNotBlankIfPresent(streamName, "streamName");
        requireNotBlankIfPresent(durableName, "durableName");
        requireNotBlankIfPresent(consumerName, "consumerName");
        requireNotBlankIfPresent(queueGroup, "queueGroup");
        requireNotBlankIfPresent(filterSubject, "filterSubject");

        if (dlqSubject != null) {
            NatsSubjectMapper.toPublishSubject(dlqSubject);
        }
        requirePositiveIfPresent(maxDeliver, "maxDeliver");
        requirePositiveIfPresent(maxAckPending, "maxAckPending");
        requirePositiveIfPresent(maxPullWaiting, "maxPullWaiting");
        requirePositiveIfPresent(maxBatch, "maxBatch");
        requirePositiveIfPresent(maxBytes, "maxBytes");
        requirePositiveIfPresent(numReplicas, "numReplicas");
        requirePositiveIfPresent(rateLimit, "rateLimit");
        requirePositiveIfPresent(startSequence, "startSequence");

        requirePositiveDurationIfPresent(ackWait, "ackWait");
        requirePositiveDurationIfPresent(maxExpires, "maxExpires");
        requirePositiveDurationIfPresent(inactiveThreshold, "inactiveThreshold");
        requirePositiveDurationIfPresent(fetchTimeout, "fetchTimeout");
        requirePositiveDurationIfPresent(heartbeatInterval, "heartbeatInterval");
        requirePositiveDurationIfPresent(idleHeartbeat, "idleHeartbeat");

        requireNonNegativeDurationIfPresent(nakDelay, "nakDelay");
        requireNonNegativeDurationIfPresent(batchWindow, "batchWindow");
        requireNonNegativeDurationIfPresent(consumerRegenBackoff, "consumerRegenBackoff");

        if (backOff != null) {
            for (Duration step : backOff) {
                if (step == null || step.isZero() || step.isNegative()) {
                    throw new IllegalArgumentException("Every backOff duration must be non-null and positive");
                }
            }
        }
        if (filterSubjects != null) {
            for (String fs : filterSubjects) {
                if (fs == null || fs.isBlank()) {
                    throw new IllegalArgumentException("filterSubjects must not contain null or blank entries");
                }
            }
        }
        if (priorityPolicy != null && (priorityGroups == null || priorityGroups.isEmpty())) {
            throw new IllegalArgumentException(
                    "priorityGroups must be non-empty when priorityPolicy is configured");
        }
        if (deliverPolicy == DeliverPolicy.ByStartSequence && startSequence == null) {
            throw new IllegalArgumentException(
                    "startSequence must be set when deliverPolicy is ByStartSequence");
        }
        if (deliverPolicy == DeliverPolicy.ByStartTime && startTime == null) {
            throw new IllegalArgumentException(
                    "startTime must be set when deliverPolicy is ByStartTime");
        }
    }

    /**
     * Validates invariants specific to durable JetStream pull consumers managed by
     * {@link NatsDurableEventConsumerManager}.
     */
    public void validateForDurablePull() {
        validate();
        if (ackPolicy != null && ackPolicy != AckPolicy.Explicit) {
            throw new IllegalArgumentException(
                    "Durable NATS pull consumers require AckPolicy.Explicit (got " + ackPolicy + ")");
        }
        if (deliverSubject != null && !deliverSubject.isBlank()) {
            throw new IllegalArgumentException(
                    "deliverSubject is push-consumer only and cannot be set on durable pull consumers");
        }
        if (deliverGroup != null && !deliverGroup.isBlank()) {
            throw new IllegalArgumentException(
                    "deliverGroup is push-consumer only and cannot be set on durable pull consumers");
        }
    }

    /**
     * Builds a native {@link ConsumerConfiguration} combining {@code cvp-eventbus-v2} defaults
     * with all non-null overrides configured on this customizer.
     *
     * @param defaultDurableName    convention-derived durable consumer name
     * @param defaultFilterSubject  partition-resolved NATS filter subject
     * @param handlerMaxDeliver     {@code handler.maxDeliver()} fallback
     * @param defaultAckWait        default {@code ackWait} from {@link NatsConsumerSettings}
     * @param defaultMaxAckPending  default {@code maxAckPending} computed from batch/instance count
     * @return immutable native JetStream {@link ConsumerConfiguration}
     */
    public ConsumerConfiguration toConsumerConfiguration(
            String defaultDurableName,
            String defaultFilterSubject,
            int handlerMaxDeliver,
            Duration defaultAckWait,
            long defaultMaxAckPending
    ) {
        Objects.requireNonNull(defaultDurableName, "defaultDurableName must not be null");
        Objects.requireNonNull(defaultFilterSubject, "defaultFilterSubject must not be null");
        Objects.requireNonNull(defaultAckWait, "defaultAckWait must not be null");
        validateForDurablePull();

        ConsumerConfiguration.Builder builder = ConsumerConfiguration.builder()
                .durable(defaultDurableName)
                .ackPolicy(AckPolicy.Explicit)
                .deliverPolicy(deliverPolicy != null ? deliverPolicy : DeliverPolicy.All)
                .ackWait(effectiveAckWait(defaultAckWait))
                .maxDeliver(effectiveMaxDeliver(handlerMaxDeliver))
                .maxAckPending(maxAckPending != null ? maxAckPending : defaultMaxAckPending);

        if (filterSubjects != null && !filterSubjects.isEmpty()) {
            builder.filterSubjects(List.copyOf(filterSubjects));
        } else {
            builder.filterSubject(filterSubject != null ? filterSubject.trim() : defaultFilterSubject);
        }

        if (consumerName != null) {
            builder.name(consumerName.trim());
        }
        if (description != null) {
            builder.description(description);
        }
        if (startSequence != null) {
            builder.startSequence(startSequence);
        }
        if (startTime != null) {
            builder.startTime(startTime);
        }
        if (replayPolicy != null) {
            builder.replayPolicy(replayPolicy);
        }
        if (rateLimit != null) {
            builder.rateLimit(rateLimit);
        }
        if (sampleFrequency != null) {
            builder.sampleFrequency(sampleFrequency);
        }
        if (maxPullWaiting != null) {
            builder.maxPullWaiting(maxPullWaiting);
        }
        if (maxBatch != null) {
            builder.maxBatch(maxBatch);
        }
        if (maxBytes != null) {
            builder.maxBytes(maxBytes);
        }
        if (maxExpires != null) {
            builder.maxExpires(maxExpires);
        }
        if (inactiveThreshold != null) {
            builder.inactiveThreshold(inactiveThreshold);
        }
        if (numReplicas != null) {
            builder.numReplicas(numReplicas);
        }
        if (memStorage != null) {
            builder.memStorage(memStorage);
        }
        if (headersOnly != null) {
            builder.headersOnly(headersOnly);
        }
        if (backOff != null && !backOff.isEmpty()) {
            builder.backoff(List.copyOf(backOff));
        }
        if (metadata != null && !metadata.isEmpty()) {
            builder.metadata(Map.copyOf(metadata));
        }
        if (pauseUntil != null) {
            builder.pauseUntil(pauseUntil);
        }
        if (priorityPolicy != null) {
            builder.priorityPolicy(priorityPolicy);
        }
        if (priorityGroups != null && !priorityGroups.isEmpty()) {
            builder.priorityGroups(List.copyOf(priorityGroups));
        }
        if (idleHeartbeat != null) {
            builder.idleHeartbeat(idleHeartbeat);
        }

        if (nativeConsumerCustomizer != null) {
            nativeConsumerCustomizer.accept(builder);
        }

        // Enforce cvp-eventbus-v2 durable pull safety invariant after any native escape hatch
        builder.ackPolicy(AckPolicy.Explicit);
        return builder.build();
    }

    /**
     * Resolves the effective durable consumer name for a given partition.
     */
    public String resolveDurableName(String defaultDurableName, int partitionIndex, int totalPartitions) {
        if (durableName == null || durableName.isBlank()) {
            return defaultDurableName;
        }
        String trimmed = durableName.trim();
        return totalPartitions > 1 ? trimmed + "-p" + partitionIndex : trimmed;
    }

    /**
     * Resolves the effective {@code maxDeliver} count (customizer overrides handler default when set).
     */
    public int effectiveMaxDeliver(int handlerMaxDeliver) {
        return maxDeliver != null ? maxDeliver : handlerMaxDeliver;
    }

    public Duration effectiveAckWait(Duration defaultAckWait) {
        return ackWait != null ? ackWait : defaultAckWait;
    }

    public Duration effectiveNakDelay(Duration defaultNakDelay) {
        return nakDelay != null ? nakDelay : defaultNakDelay;
    }

    public Duration effectiveFetchTimeout(Duration defaultFetchTimeout) {
        return fetchTimeout != null ? fetchTimeout : defaultFetchTimeout;
    }

    public Duration effectiveBatchWindow(Duration defaultBatchWindow) {
        return batchWindow != null ? batchWindow : defaultBatchWindow;
    }

    public Duration effectiveConsumerRegenBackoff(Duration defaultBackoff) {
        return consumerRegenBackoff != null ? consumerRegenBackoff : defaultBackoff;
    }

    /**
     * Computes a safe effective heartbeat interval strictly smaller than the effective {@code ackWait}.
     */
    public Duration effectiveHeartbeatInterval(Duration defaultHeartbeat, Duration effectiveAckWait) {
        Duration chosen = heartbeatInterval != null ? heartbeatInterval : defaultHeartbeat;
        long halfAckWaitMs = Math.max(50L, effectiveAckWait.toMillis() / 2L);
        long configuredMs = Math.max(50L, chosen.toMillis());
        return Duration.ofMillis(Math.min(configuredMs, halfAckWaitMs));
    }

    private static void requireNotBlankIfPresent(String value, String fieldName) {
        if (value != null && value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank when provided");
        }
    }

    private static void requirePositiveIfPresent(Number value, String fieldName) {
        if (value != null && value.longValue() < 1L) {
            throw new IllegalArgumentException(fieldName + " must be >= 1, got " + value);
        }
    }

    private static void requirePositiveDurationIfPresent(Duration value, String fieldName) {
        if (value != null && (value.isZero() || value.isNegative())) {
            throw new IllegalArgumentException(fieldName + " must be positive, got " + value);
        }
    }

    private static void requireNonNegativeDurationIfPresent(Duration value, String fieldName) {
        if (value != null && value.isNegative()) {
            throw new IllegalArgumentException(fieldName + " must not be negative, got " + value);
        }
    }
}
