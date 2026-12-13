package com.convpack.eventbus.v2.api;

import io.cloudevents.CloudEvent;

import java.util.concurrent.CompletableFuture;

/**
 * Broker-agnostic publisher supporting CloudEvents v1.0, raw binary payloads ({@link RawEvent}),
 * fire-and-forget (at-most-once) and durable/confirmed (at-least-once) semantics,
 * synchronous and asynchronous publishing, and deterministic partitioned routing.
 *
 * <p>All destinations accept only validated {@link CvpEventBusSubject} instances constructed
 * via {@link CvpEventBusSubjects}. Implementations must be thread-safe.
 */
public interface CvpEventPublisher {

    // -------------------------------------------------------------------------
    // CloudEvent v1.0 publishing
    // -------------------------------------------------------------------------

    /**
     * Publishes a {@link CloudEvent} in fire-and-forget mode (at-most-once, no broker persistence ack).
     *
     * @param subject validated destination subject
     * @param event   CloudEvent v1.0 instance
     * @return publish receipt
     */
    PublishResult publish(CvpEventBusSubject subject, CloudEvent event);

    /**
     * Builds a {@link CloudEvent} from {@code payload} using configured defaults and publishes it
     * in fire-and-forget mode.
     *
     * @param subject   validated destination subject
     * @param eventType CloudEvents {@code type}
     * @param payload   domain object (POJO, Java record, or Protobuf message)
     * @return publish receipt
     */
    PublishResult publish(CvpEventBusSubject subject, String eventType, Object payload);

    /**
     * Publishes a {@link CloudEvent} to a durable stream and blocks until broker acknowledgment.
     *
     * @param subject validated destination subject
     * @param event   CloudEvent v1.0 instance
     * @return confirmed publish receipt
     */
    PublishResult publishDurable(CvpEventBusSubject subject, CloudEvent event);

    /**
     * Builds a {@link CloudEvent} from {@code payload} and publishes it durably with broker confirmation.
     *
     * @param subject   validated destination subject
     * @param eventType CloudEvents {@code type}
     * @param payload   domain object (POJO, Java record, or Protobuf message)
     * @return confirmed publish receipt
     */
    PublishResult publishDurable(CvpEventBusSubject subject, String eventType, Object payload);

    /**
     * Asynchronously publishes a {@link CloudEvent} in fire-and-forget mode.
     */
    CompletableFuture<PublishResult> publishAsync(CvpEventBusSubject subject, CloudEvent event);

    /**
     * Asynchronously builds and publishes a {@link CloudEvent} in fire-and-forget mode.
     */
    CompletableFuture<PublishResult> publishAsync(CvpEventBusSubject subject, String eventType, Object payload);

    /**
     * Asynchronously publishes a {@link CloudEvent} to a durable stream, completing upon broker ack.
     */
    CompletableFuture<PublishResult> publishDurableAsync(CvpEventBusSubject subject, CloudEvent event);

    /**
     * Asynchronously builds and durably publishes a {@link CloudEvent}, completing upon broker ack.
     */
    CompletableFuture<PublishResult> publishDurableAsync(CvpEventBusSubject subject, String eventType, Object payload);

    // -------------------------------------------------------------------------
    // Raw binary event publishing (for handlers with useCloudEvent() == false)
    // -------------------------------------------------------------------------

    /**
     * Publishes a {@link RawEvent} in fire-and-forget mode (at-most-once).
     *
     * @param subject  validated destination subject
     * @param rawEvent immutable raw event containing {@code eventId} and payload bytes
     * @return publish receipt
     */
    PublishResult publishRaw(CvpEventBusSubject subject, RawEvent rawEvent);

    /**
     * Publishes a {@link RawEvent} durably and blocks until broker acknowledgment.
     *
     * @param subject  validated destination subject
     * @param rawEvent immutable raw event containing {@code eventId} and payload bytes
     * @return confirmed publish receipt
     */
    PublishResult publishRawDurable(CvpEventBusSubject subject, RawEvent rawEvent);

    /**
     * Asynchronously publishes a {@link RawEvent} in fire-and-forget mode.
     */
    CompletableFuture<PublishResult> publishRawAsync(CvpEventBusSubject subject, RawEvent rawEvent);

    /**
     * Asynchronously publishes a {@link RawEvent} durably, completing upon broker ack.
     */
    CompletableFuture<PublishResult> publishRawDurableAsync(CvpEventBusSubject subject, RawEvent rawEvent);

    // -------------------------------------------------------------------------
    // Partitioned publishing convenience helpers (<subject>.partition.<index>)
    // -------------------------------------------------------------------------

    /**
     * Publishes a {@link CloudEvent} in fire-and-forget mode to the deterministic partition
     * {@code <subject>.partition.<hash(partitionKey) % totalPartitions>}.
     */
    default PublishResult publishPartitioned(
            CvpEventBusSubject baseSubject,
            String partitionKey,
            int totalPartitions,
            CloudEvent event
    ) {
        return publish(CvpEventBusSubjects.resolvePartitionForKey(baseSubject, partitionKey, totalPartitions), event);
    }

    /**
     * Publishes a {@link CloudEvent} durably to the deterministic partition
     * {@code <subject>.partition.<hash(partitionKey) % totalPartitions>}.
     */
    default PublishResult publishDurablePartitioned(
            CvpEventBusSubject baseSubject,
            String partitionKey,
            int totalPartitions,
            CloudEvent event
    ) {
        return publishDurable(CvpEventBusSubjects.resolvePartitionForKey(baseSubject, partitionKey, totalPartitions), event);
    }

    /**
     * Builds and durably publishes a {@link CloudEvent} from {@code payload} to the deterministic partition
     * {@code <subject>.partition.<hash(partitionKey) % totalPartitions>}.
     */
    default PublishResult publishDurablePartitioned(
            CvpEventBusSubject baseSubject,
            String partitionKey,
            int totalPartitions,
            String eventType,
            Object payload
    ) {
        return publishDurable(
                CvpEventBusSubjects.resolvePartitionForKey(baseSubject, partitionKey, totalPartitions),
                eventType,
                payload
        );
    }

    /**
     * Publishes a {@link RawEvent} durably to the deterministic partition
     * {@code <subject>.partition.<hash(partitionKey) % totalPartitions>}.
     */
    default PublishResult publishRawDurablePartitioned(
            CvpEventBusSubject baseSubject,
            String partitionKey,
            int totalPartitions,
            RawEvent rawEvent
    ) {
        return publishRawDurable(
                CvpEventBusSubjects.resolvePartitionForKey(baseSubject, partitionKey, totalPartitions),
                rawEvent
        );
    }
}
