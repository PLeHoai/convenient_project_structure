package com.convpack.eventbus.broker.nats;

import com.convpack.eventbus.api.CvpEventBusSubject;
import com.convpack.eventbus.api.CvpHandlerConfigCustomizer;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.DeliverPolicy;
import lombok.Builder;
import lombok.Getter;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Lombok {@code @Builder}-powered NATS handler configuration customizer implementing
 * {@link CvpHandlerConfigCustomizer}.
 *
 * <p>Combines shared {@code cvp-eventbus} constraints (such as {@link CvpEventBusSubject}
 * conversion to NATS subject syntax, durability, concurrency, and DLQ subject) with native
 * NATS Core and JetStream {@link ConsumerConfiguration} options.
 *
 * <p>Example:
 * <pre>{@code
 * NatsHandlerConfigCustomizer.builder()
 *     .subject(OrderSubjects.ORDER_CREATED)
 *     .durable(true)
 *     .streamName("CVP_ORDERS")
 *     .durableName("order-projection-worker")
 *     .dlqSubject(OrderSubjects.ORDER_DLQ)
 *     .maxDeliver(5)
 *     .ackWait(Duration.ofSeconds(30))
 *     .concurrency(4)
 *     .build();
 * }</pre>
 */
@Getter
@Builder(toBuilder = true)
public final class NatsHandlerConfigCustomizer implements CvpHandlerConfigCustomizer<NatsHandlerConfig> {

    private static final Duration DEFAULT_ACK_WAIT = Duration.ofSeconds(30);
    private static final Duration DEFAULT_NAK_DELAY = Duration.ofSeconds(2);
    private static final long DEFAULT_MAX_DELIVER = 5L;
    private static final long DEFAULT_MAX_ACK_PENDING = 1000L;

    /** Logical event bus subject converted to a NATS subject by {@link NatsSubjectMapper}. */
    private final CvpEventBusSubject subject;

    /** Optional logical Dead-Letter Queue subject for poison pills. */
    private final CvpEventBusSubject dlqSubject;

    /** Enables NATS JetStream durable pull consumption; {@code false} uses NATS Core fire-and-forget. */
    @Builder.Default
    private final boolean durable = false;

    /** Optional NATS Core load-balancing queue group (applies when {@code durable == false}). */
    private final String queueGroup;

    /** JetStream stream name (required when {@code durable == true}). */
    private final String streamName;

    /** JetStream durable consumer name (required when {@code durable == true}). */
    private final String durableName;

    /** JetStream delivery policy (defaults to {@link DeliverPolicy#All}). */
    @Builder.Default
    private final DeliverPolicy deliverPolicy = DeliverPolicy.All;

    /** JetStream ack wait timeout (defaults to 30 seconds). */
    @Builder.Default
    private final Duration ackWait = DEFAULT_ACK_WAIT;

    /** Maximum delivery attempts before JetStream stops redelivering (defaults to 5). */
    @Builder.Default
    private final long maxDeliver = DEFAULT_MAX_DELIVER;

    /** Maximum number of unacknowledged messages in flight per consumer (defaults to 1000). */
    @Builder.Default
    private final long maxAckPending = DEFAULT_MAX_ACK_PENDING;

    /** Default delay applied when a handler throws {@code RetryableEventException} without a custom delay. */
    @Builder.Default
    private final Duration nakDelay = DEFAULT_NAK_DELAY;

    /** Number of concurrent dispatch workers (defaults to 1). */
    @Builder.Default
    private final int concurrency = 1;

    /** Whether the container should auto-provision the JetStream stream if missing (defaults to {@code true}). */
    @Builder.Default
    private final boolean autoProvisionStream = true;

    /** Optional escape hatch to customize the native JetStream {@link ConsumerConfiguration.Builder}. */
    private final Consumer<ConsumerConfiguration.Builder> nativeConsumerCustomizer;

    @Override
    public NatsHandlerConfig apply() {
        Objects.requireNonNull(subject, "NatsHandlerConfigCustomizer.subject must not be null");
        String resolvedSubject = NatsSubjectMapper.toSubscribeSubject(subject);

        if (dlqSubject != null) {
            NatsSubjectMapper.toPublishSubject(dlqSubject);
        }
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1, got " + concurrency);
        }

        Duration effectiveAckWait = ackWait != null ? ackWait : DEFAULT_ACK_WAIT;
        Duration effectiveNakDelay = nakDelay != null ? nakDelay : DEFAULT_NAK_DELAY;
        long effectiveMaxDeliver = maxDeliver > 0 ? maxDeliver : DEFAULT_MAX_DELIVER;
        long effectiveMaxAckPending = maxAckPending > 0 ? maxAckPending : DEFAULT_MAX_ACK_PENDING;

        ConsumerConfiguration nativeConfig = null;
        if (durable) {
            if (streamName == null || streamName.isBlank()) {
                throw new IllegalArgumentException("streamName must be configured when durable=true");
            }
            if (durableName == null || durableName.isBlank()) {
                throw new IllegalArgumentException("durableName must be configured when durable=true");
            }
            ConsumerConfiguration.Builder ccBuilder = ConsumerConfiguration.builder()
                    .durable(durableName.trim())
                    .filterSubject(resolvedSubject)
                    .ackPolicy(AckPolicy.Explicit)
                    .deliverPolicy(deliverPolicy != null ? deliverPolicy : DeliverPolicy.All)
                    .ackWait(effectiveAckWait)
                    .maxDeliver(effectiveMaxDeliver)
                    .maxAckPending(effectiveMaxAckPending);

            if (nativeConsumerCustomizer != null) {
                nativeConsumerCustomizer.accept(ccBuilder);
            }
            // Enforce cvp-eventbus invariants after optional native customization
            ccBuilder.ackPolicy(AckPolicy.Explicit);
            nativeConfig = ccBuilder.build();
        }

        return new NatsHandlerConfig(
                subject,
                resolvedSubject,
                durable,
                concurrency,
                Optional.ofNullable(dlqSubject),
                queueGroup,
                streamName != null ? streamName.trim() : null,
                durableName != null ? durableName.trim() : null,
                effectiveAckWait,
                effectiveMaxDeliver,
                effectiveMaxAckPending,
                effectiveNakDelay,
                autoProvisionStream,
                nativeConfig
        );
    }
}
