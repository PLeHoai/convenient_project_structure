package com.convpack.eventbus.v2.idempotency;

import java.util.Objects;

/**
 * Builds deterministic, handler-scoped idempotency keys safe for all built-in backends
 * (In-Memory, Redis, and NATS JetStream Key-Value, where keys must only contain
 * {@code [A-Za-z0-9\-_/.=]}).
 *
 * <p>Scoping keys by handler identity ensures that two distinct consumers subscribing to
 * the same subject do not block each other in a shared idempotency store.
 */
public final class IdempotencyKeyBuilder {

    private IdempotencyKeyBuilder() {
    }

    /**
     * Builds a sanitized, handler-scoped key formatted as {@code <sanitizedScope>.<sanitizedEventId>}.
     *
     * @param handlerScope stable handler identifier (e.g. consumer name or handler class + subject)
     * @param eventId      unique event identifier (CloudEvent {@code id} or {@code RawEvent.eventId()})
     * @return sanitized key safe for NATS KV, Redis, and In-Memory stores
     */
    public static String buildKey(String handlerScope, String eventId) {
        Objects.requireNonNull(handlerScope, "handlerScope must not be null");
        Objects.requireNonNull(eventId, "eventId must not be null");
        String cleanScope = sanitizeSegment(handlerScope);
        String cleanEventId = sanitizeSegment(eventId);
        if (cleanScope.isEmpty() || cleanEventId.isEmpty()) {
            throw new IllegalArgumentException(
                    "Both handlerScope and eventId must contain at least one valid character");
        }
        return cleanScope + "." + cleanEventId;
    }

    /**
     * Sanitizes a raw token into NATS KV-safe characters ({@code [A-Za-z0-9\-_]}).
     */
    public static String sanitizeSegment(String raw) {
        String trimmed = raw.trim();
        StringBuilder sb = new StringBuilder(trimmed.length());
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if ((c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9')
                    || c == '-'
                    || c == '_') {
                sb.append(c);
            } else {
                sb.append('_');
            }
        }
        return sb.toString();
    }
}
