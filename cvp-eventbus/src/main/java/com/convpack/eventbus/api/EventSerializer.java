package com.convpack.eventbus.api;

import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;

import java.net.URI;
import java.util.Optional;

/**
 * Pluggable serializer contract converting domain objects to/from {@link CloudEventData}
 * (for Binary Mode) and full {@link CloudEvent} envelopes to/from bytes (for Structured Mode).
 *
 * <p>Implementations must be thread-safe and throw
 * {@link com.convpack.eventbus.api.exception.EventSerializationException} on malformed payloads
 * so durable consumers can treat them as non-retryable poison pills.
 */
public interface EventSerializer {

    /**
     * Returns whether this serializer can encode/decode the given domain payload class.
     *
     * @param payloadType Java class of the payload
     * @return {@code true} if supported
     */
    boolean supportsPayload(Class<?> payloadType);

    /**
     * Returns whether this serializer handles the given {@code datacontenttype} or
     * structured CloudEvents media type (e.g. {@code application/json},
     * {@code application/protobuf}, {@code application/cloudevents+json},
     * {@code application/cloudevents+protobuf}).
     *
     * @param contentType MIME content type (may include parameters such as {@code ; charset=utf-8})
     * @return {@code true} if supported
     */
    boolean supportsContentType(String contentType);

    /**
     * Primary MIME type for Binary Mode {@code datacontenttype} (e.g. {@code application/json}
     * or {@code application/protobuf}).
     *
     * @return MIME type string
     */
    String dataContentType();

    /**
     * Primary MIME type for Structured Mode payloads (e.g. {@code application/cloudevents+json}
     * or {@code application/cloudevents+protobuf}).
     *
     * @return structured CloudEvents MIME type string
     */
    String structuredContentType();

    /**
     * Serializes a domain object into {@link CloudEventData}.
     *
     * @param payload domain object (POJO, Java record, or Protobuf message)
     * @return serialized {@link CloudEventData}
     */
    CloudEventData serializeData(Object payload);

    /**
     * Deserializes the data payload of a {@link CloudEvent} into the requested Java type.
     *
     * @param event      incoming CloudEvent
     * @param targetType expected domain payload class
     * @param <T>        target Java type
     * @return deserialized domain object
     */
    <T> T deserializeData(CloudEvent event, Class<T> targetType);

    /**
     * Serializes a full {@link CloudEvent} in Structured Content Mode.
     *
     * @param event CloudEvent to serialize
     * @return structured wire bytes
     */
    byte[] serializeStructured(CloudEvent event);

    /**
     * Deserializes a full {@link CloudEvent} from Structured Content Mode bytes.
     *
     * @param bytes structured wire bytes
     * @return decoded {@link CloudEvent}
     */
    CloudEvent deserializeStructured(byte[] bytes);

    /**
     * Optionally resolves a {@code dataschema} {@link URI} for the given domain payload
     * (for example, {@code urn:protobuf:convpack.events.v1.OrderCreatedEvent}).
     *
     * @param payload domain payload instance
     * @return optional schema URI
     */
    default Optional<URI> resolveDataSchema(Object payload) {
        return Optional.empty();
    }
}
