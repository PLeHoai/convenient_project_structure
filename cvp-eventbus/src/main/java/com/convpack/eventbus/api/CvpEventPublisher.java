package com.convpack.eventbus.api;

import io.cloudevents.CloudEvent;

import java.util.concurrent.CompletableFuture;

/**
 * Broker-agnostic CloudEvents v1.0 publisher supporting both fire-and-forget (at-most-once)
 * and durable/confirmed (at-least-once) semantics, synchronously and asynchronously.
 *
 * <p>Implementations must be thread-safe.
 */
public interface CvpEventPublisher {

    /**
     * Publishes a {@link CloudEvent} in fire-and-forget mode (at-most-once, no broker persistence ack).
     *
     * @param subject logical destination subject
     * @param event   CloudEvent v1.0 instance
     * @return publish receipt
     */
    PublishResult publish(CvpEventBusSubject subject, CloudEvent event);

    /**
     * Convenience overload that builds a {@link CloudEvent} from {@code payload} using
     * configured defaults and publishes it in fire-and-forget mode.
     *
     * @param subject   logical destination subject
     * @param eventType CloudEvents {@code type}
     * @param payload   domain object (POJO, record, or Protobuf message)
     * @return publish receipt
     */
    PublishResult publish(CvpEventBusSubject subject, String eventType, Object payload);

    /**
     * Publishes a {@link CloudEvent} to a durable stream and blocks until broker acknowledgment
     * (e.g. NATS JetStream {@code PublishAck}).
     *
     * @param subject logical destination subject
     * @param event   CloudEvent v1.0 instance
     * @return confirmed publish receipt with stream and sequence metadata
     */
    PublishResult publishDurable(CvpEventBusSubject subject, CloudEvent event);

    /**
     * Convenience overload that builds a {@link CloudEvent} from {@code payload} and publishes
     * it durably with broker confirmation.
     *
     * @param subject   logical destination subject
     * @param eventType CloudEvents {@code type}
     * @param payload   domain object (POJO, record, or Protobuf message)
     * @return confirmed publish receipt
     */
    PublishResult publishDurable(CvpEventBusSubject subject, String eventType, Object payload);

    /**
     * Asynchronously publishes a {@link CloudEvent} in fire-and-forget mode.
     *
     * @param subject logical destination subject
     * @param event   CloudEvent v1.0 instance
     * @return future completing with publish receipt
     */
    CompletableFuture<PublishResult> publishAsync(CvpEventBusSubject subject, CloudEvent event);

    /**
     * Asynchronously builds and publishes a {@link CloudEvent} in fire-and-forget mode.
     *
     * @param subject   logical destination subject
     * @param eventType CloudEvents {@code type}
     * @param payload   domain object
     * @return future completing with publish receipt
     */
    CompletableFuture<PublishResult> publishAsync(CvpEventBusSubject subject, String eventType, Object payload);

    /**
     * Asynchronously publishes a {@link CloudEvent} to a durable stream and completes upon broker ack.
     *
     * @param subject logical destination subject
     * @param event   CloudEvent v1.0 instance
     * @return future completing with confirmed publish receipt
     */
    CompletableFuture<PublishResult> publishDurableAsync(CvpEventBusSubject subject, CloudEvent event);

    /**
     * Asynchronously builds and durably publishes a {@link CloudEvent}, completing upon broker ack.
     *
     * @param subject   logical destination subject
     * @param eventType CloudEvents {@code type}
     * @param payload   domain object
     * @return future completing with confirmed publish receipt
     */
    CompletableFuture<PublishResult> publishDurableAsync(CvpEventBusSubject subject, String eventType, Object payload);
}
