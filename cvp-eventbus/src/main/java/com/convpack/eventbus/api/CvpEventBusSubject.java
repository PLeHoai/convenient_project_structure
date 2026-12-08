package com.convpack.eventbus.api;

import java.util.List;
import java.util.Objects;

/**
 * Broker-agnostic logical event routing destination.
 *
 * <p>Consuming microservices typically implement this interface via a domain {@code enum} or
 * {@code record}, and pass it into broker-specific {@link CvpHandlerConfigCustomizer} builders
 * or {@link CvpEventPublisher} calls. Each broker adapter translates the logical segments into
 * its native addressing scheme (e.g., dot-delimited NATS subjects, sanitized Kafka topics, or
 * AMQP routing keys).
 */
@FunctionalInterface
public interface CvpEventBusSubject {

    /**
     * Returns the canonical dot-separated logical subject name
     * (for example, {@code "cvp.orders.created"}).
     *
     * @return non-blank canonical subject string
     */
    String canonicalName();

    /**
     * Returns the logical segments split on {@code '.'}.
     *
     * @return immutable list of non-empty subject segments
     */
    default List<String> segments() {
        String name = Objects.requireNonNull(canonicalName(), "canonicalName must not be null").trim();
        if (name.isEmpty()) {
            throw new IllegalArgumentException("CvpEventBusSubject canonicalName must not be blank");
        }
        return List.of(name.split("\\."));
    }

    /**
     * Convenience factory for creating a simple {@link CvpEventBusSubject} from a canonical string.
     *
     * @param canonicalName dot-separated subject name
     * @return immutable subject instance
     */
    static CvpEventBusSubject of(String canonicalName) {
        return new SimpleEventBusSubject(canonicalName);
    }

    /**
     * Convenience factory joining structured segments (e.g. domain, entity, action) with {@code '.'}.
     *
     * @param segments non-empty subject segments
     * @return immutable subject instance
     */
    static CvpEventBusSubject ofSegments(String... segments) {
        Objects.requireNonNull(segments, "segments must not be null");
        if (segments.length == 0) {
            throw new IllegalArgumentException("At least one subject segment is required");
        }
        for (String segment : segments) {
            if (segment == null || segment.isBlank()) {
                throw new IllegalArgumentException("Subject segments must not be null or blank");
            }
        }
        return new SimpleEventBusSubject(String.join(".", segments));
    }
}
