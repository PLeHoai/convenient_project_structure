package com.convpack.eventbus.v2.api;

import java.util.List;

/**
 * Declarative durable stream/queue initializer contract for {@code cvp-eventbus-v2}.
 *
 * <p>Following the zero-boilerplate philosophy of {@link CvpEventHandler}, consuming
 * applications simply declare Spring beans implementing this interface to define their
 * durable streams (e.g. NATS JetStream streams) with retention policies, storage limits,
 * replication, and typed {@link CvpEventBusSubject} bindings. The matching
 * {@link CvpEventBusStreamInitializerManager} handles all broker create/update boilerplate
 * automatically during startup — <strong>before</strong> any consumer managers start.
 *
 * <p><strong>Coordination with Durable Consumers:</strong>
 * After all initializers run, durable consumer managers (such as
 * {@code NatsDurableEventConsumerManager}) still verify and auto-merge any missing
 * partition subjects ({@code <subject>.partition.<0..P-1>}) or DLQ subjects
 * ({@code <subject>.dlq}) onto matching streams so consumer binding never fails.
 */
public interface CvpEventBusDurableStreamInitializer {

    /**
     * Returns the target message broker type (e.g. {@link CvpBrokerType#NATS}).
     * Only the matching {@link CvpEventBusStreamInitializerManager} executes this initializer.
     *
     * @return non-null broker type
     */
    CvpBrokerType brokerType();

    /**
     * Returns the durable stream or queue name to provision on the target broker
     * (e.g. {@code "CVP_ORDERS"}).
     *
     * @return non-blank broker stream name
     */
    String streamName();

    /**
     * Returns the typed {@link CvpEventBusSubject} patterns owned by this stream.
     *
     * @return non-empty list of validated subjects created via {@link CvpEventBusSubjects}
     */
    List<CvpEventBusSubject> subjects();

    /**
     * Returns whether an already-existing stream on the broker should be updated in place
     * with changes from this initializer (while safely preserving existing subjects and
     * broker-immutable fields such as JetStream {@code StorageType}).
     *
     * @return {@code true} by default
     */
    default boolean autoUpdate() {
        return true;
    }

    /**
     * Optional broker-specific stream configuration customizer (for example,
     * {@code CvpNatsStreamConfigCustomizer.builder()...build()}).
     *
     * <p>When {@code null}, the broker manager applies its configured defaults
     * (e.g. {@code cvp.eventbus.nats.default-stream-storage-type}).
     *
     * @return optional customizer whose {@code brokerType()} must match {@link #brokerType()},
     *         or {@code null} to use broker defaults
     */
    default CvpEventBusStreamConfigCustomizer streamConfigCustomizer() {
        return null;
    }
}
