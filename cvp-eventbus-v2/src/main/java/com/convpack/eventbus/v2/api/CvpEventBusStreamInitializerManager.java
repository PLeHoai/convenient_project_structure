package com.convpack.eventbus.v2.api;

import java.util.List;

/**
 * Broker-specific orchestrator responsible for executing
 * {@link CvpEventBusDurableStreamInitializer} beans matching its {@link #brokerType()}.
 *
 * <p>Invoked during Phase 1 of {@code CvpEventBusV2Lifecycle} startup — strictly prior to
 * starting any {@link EventConsumerManager} — so developer-declared stream topologies,
 * retention limits, and replication settings are provisioned before consumers bind.
 */
public interface CvpEventBusStreamInitializerManager {

    /**
     * Returns the exact broker type handled by this initializer manager.
     *
     * @return non-null broker type
     */
    CvpBrokerType brokerType();

    /**
     * Filters {@code initializers} to those matching {@link #brokerType()}, validates each
     * initializer and its optional {@link CvpEventBusStreamConfigCustomizer}, and provisions
     * or updates the corresponding durable streams/queues on the broker.
     *
     * @param initializers all discovered durable stream initializers (non-null)
     */
    void initializeStreams(List<CvpEventBusDurableStreamInitializer> initializers);
}
