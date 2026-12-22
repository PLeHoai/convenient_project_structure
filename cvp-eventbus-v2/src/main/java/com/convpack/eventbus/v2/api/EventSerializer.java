package com.convpack.eventbus.v2.api;

import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;

import java.net.URI;
import java.util.Optional;

/**
 * Pluggable serializer contract converting domain objects to/from {@link CloudEventData}
 * (for Binary Mode) and full {@link CloudEvent} envelopes to/from bytes (for Structured Mode).
 *
 * <p>Implementations must be thread-safe and throw
 * {@link com.convpack.eventbus.v2.api.exception.CvpEventSerializationException} on malformed payloads
 * so durable consumers treat them as non-retryable poison pills.
 */
public interface EventSerializer {

    boolean supportsPayload(Class<?> payloadType);

    boolean supportsContentType(String contentType);

    String dataContentType();

    String structuredContentType();

    CloudEventData serializeData(Object payload);

    <T> T deserializeData(CloudEvent event, Class<T> targetType);

    byte[] serializeStructured(CloudEvent event);

    CloudEvent deserializeStructured(byte[] bytes);

    default Optional<URI> resolveDataSchema(Object payload) {
        return Optional.empty();
    }
}
