package com.convpack.eventbus.v2.api;

import java.time.Duration;
import java.util.List;

/**
 * Broker- and durability-specific consumer manager contract.
 *
 * <p>Each broker module provides dedicated implementations (for example,
 * {@code NatsDurableEventConsumerManager} and {@code NatsNonDurableEventConsumerManager})
 * that strictly accept only {@link CvpEventHandler} beans whose {@link CvpEventHandler#handlerType()}
 * equals {@link #brokerType()} and whose {@link CvpEventHandler#isDurable()} equals
 * {@link #supportsDurable()}.
 *
 * <p>Implementations must be thread-safe and support graceful in-flight draining during {@link #stop(Duration)}.
 */
public interface EventConsumerManager {

    /**
     * Returns the exact {@link CvpBrokerType} handled by this manager.
     *
     * @return target broker type
     */
    CvpBrokerType brokerType();

    /**
     * Returns whether this manager manages durable ({@code true}) or non-durable ({@code false}) handlers.
     *
     * @return {@code true} for durable managers, {@code false} for fire-and-forget managers
     */
    boolean supportsDurable();

    /**
     * Starts consumers for all matching handlers in the provided list.
     * Handlers whose {@link CvpEventHandler#handlerType()} or {@link CvpEventHandler#isDurable()}
     * do not match this manager are ignored.
     *
     * @param handlers discovered and validated {@link CvpEventHandler} beans
     */
    void start(List<CvpEventHandler> handlers);

    /**
     * Stops fetching new messages, drains in-flight batches up to {@code drainTimeout},
     * and releases broker consumer resources cleanly.
     *
     * @param drainTimeout maximum graceful drain duration
     */
    void stop(Duration drainTimeout);

    /**
     * Returns whether this manager is currently running.
     *
     * @return {@code true} if active
     */
    boolean isRunning();
}
