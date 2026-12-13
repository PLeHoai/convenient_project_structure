package com.convpack.eventbus.v2.api;

import java.util.Objects;
import java.util.Optional;

/**
 * Immutable receipt returned after publishing a CloudEvent or {@link RawEvent}.
 *
 * @param eventId     event identifier (CloudEvent {@code id} or {@link RawEvent#eventId()})
 * @param destination resolved broker-native destination (e.g. NATS subject)
 * @param durable     {@code true} if confirmed by a durable broker stream (e.g. JetStream PublishAck)
 * @param stream      broker stream identifier when durable, or {@code null} for fire-and-forget
 * @param sequence    broker sequence number when durable, or {@code -1} for fire-and-forget
 */
public record PublishResult(
        String eventId,
        String destination,
        boolean durable,
        String stream,
        long sequence
) {
    public PublishResult {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(destination, "destination must not be null");
    }

    /**
     * Creates a receipt for a fire-and-forget (at-most-once) publish.
     */
    public static PublishResult fireAndForget(String eventId, String destination) {
        return new PublishResult(eventId, destination, false, null, -1L);
    }

    /**
     * Creates a receipt for a durable, broker-confirmed publish.
     */
    public static PublishResult durableConfirmed(String eventId, String destination, String stream, long sequence) {
        return new PublishResult(eventId, destination, true, stream, sequence);
    }

    /**
     * Optional broker stream identifier.
     */
    public Optional<String> streamOptional() {
        return Optional.ofNullable(stream);
    }
}
