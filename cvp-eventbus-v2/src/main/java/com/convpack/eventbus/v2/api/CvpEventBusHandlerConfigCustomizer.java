package com.convpack.eventbus.v2.api;

/**
 * Broker-typed configuration customizer contract for {@link CvpEventHandler} beans.
 *
 * <p>Implementing this interface acts as a compile-time and startup-time guarantee that a
 * customizer targets a specific {@link CvpBrokerType}. Each broker's
 * {@link EventConsumerManager} inspects {@link CvpEventHandler#configCustomizer()}, verifies
 * that {@link #brokerType()} matches {@link CvpEventHandler#handlerType()}, and downcasts
 * safely to its concrete broker customizer (for example,
 * {@code CvpNatsHandlerConfigCustomizer} for {@link CvpBrokerType#NATS}).
 *
 * <p>Implementations should be immutable and thread-safe. Override {@link #validate()} to
 * perform fail-fast invariant checks at application startup before any broker resources are
 * provisioned.
 */
public interface CvpEventBusHandlerConfigCustomizer {

    /**
     * Returns the target broker type that this customizer applies to.
     *
     * @return non-null {@link CvpBrokerType}
     */
    CvpBrokerType brokerType();

    /**
     * Optional startup validation hook invoked by {@code HandlerContractValidator} prior to
     * consumer provisioning. Implementations should throw {@link IllegalArgumentException}
     * (or {@link com.convpack.eventbus.v2.api.exception.CvpInvalidEventHandlerException}) when
     * any configured property violates broker or EventBus invariants.
     */
    default void validate() {
        // No-op by default so lightweight customizers require zero boilerplate.
    }
}
