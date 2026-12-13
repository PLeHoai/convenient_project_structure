package com.convpack.eventbus.v2.api;

/**
 * Broker-typed configuration customizer contract for {@link CvpEventBusDurableStreamInitializer}.
 *
 * <p>Mirrors {@link CvpEventBusHandlerConfigCustomizer} for durable broker stream/queue
 * declarations so each broker's {@link CvpEventBusStreamInitializerManager} can verify
 * {@link #brokerType()} and apply broker-native settings (for example,
 * {@code CvpNatsStreamConfigCustomizer} wrapping NATS JetStream {@code StreamConfiguration})
 * without leaking broker dependencies into the pure API layer.
 */
public interface CvpEventBusStreamConfigCustomizer {

    /**
     * Returns the target broker type that this stream customizer applies to.
     *
     * @return non-null {@link CvpBrokerType}
     */
    CvpBrokerType brokerType();

    /**
     * Optional startup validation hook invoked by {@link CvpEventBusStreamInitializerManager}
     * before creating or updating broker streams/queues.
     */
    default void validate() {
        // No-op by default.
    }
}
