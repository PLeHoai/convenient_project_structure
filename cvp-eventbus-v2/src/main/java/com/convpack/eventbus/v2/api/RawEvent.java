package com.convpack.eventbus.v2.api;

import java.util.Arrays;
import java.util.Objects;

/**
 * Immutable raw message payload delivered to handlers where
 * {@link CvpEventHandler#useCloudEvent()} returns {@code false}.
 *
 * <p>Defensively copies the underlying byte array to guarantee immutability and thread-safety,
 * and avoids printing raw binary payload bytes in {@link #toString()}.
 *
 * @param eventId unique event identifier (sourced from broker message ID headers or broker sequence)
 * @param data    raw payload bytes (never {@code null}; empty array when message has no body)
 */
public record RawEvent(String eventId, byte[] data) {

    public RawEvent {
        Objects.requireNonNull(eventId, "eventId must not be null");
        if (eventId.isBlank()) {
            throw new IllegalArgumentException("eventId must not be blank");
        }
        data = data != null ? Arrays.copyOf(data, data.length) : new byte[0];
    }

    @Override
    public byte[] data() {
        return Arrays.copyOf(data, data.length);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RawEvent other)) {
            return false;
        }
        return eventId.equals(other.eventId) && Arrays.equals(data, other.data);
    }

    @Override
    public int hashCode() {
        int result = eventId.hashCode();
        result = 31 * result + Arrays.hashCode(data);
        return result;
    }

    @Override
    public String toString() {
        return "RawEvent[eventId=" + eventId + ", bytes=" + data.length + "]";
    }
}
