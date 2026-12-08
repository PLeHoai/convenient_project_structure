package com.convpack.eventbus.serializer;

import com.convpack.eventbus.api.CloudEventFactory;
import com.convpack.eventbus.api.EventSerializer;
import com.convpack.eventbus.api.exception.EventSerializationException;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;

import java.net.URI;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Thread-safe delegating {@link EventSerializer} that selects the appropriate concrete
 * serializer (e.g., {@link ProtobufEventSerializer} or {@link JsonEventSerializer})
 * by payload Java type or CloudEvents media content type.
 */
public final class CompositeEventSerializer implements EventSerializer, CloudEventFactory.PayloadContentTypeResolver {

    private final List<EventSerializer> delegates;

    /**
     * Creates a composite serializer from an ordered list of delegates.
     * Earlier delegates take precedence when multiple serializers match.
     *
     * @param delegates non-empty list of concrete {@link EventSerializer} instances
     */
    public CompositeEventSerializer(List<EventSerializer> delegates) {
        Objects.requireNonNull(delegates, "delegates must not be null");
        if (delegates.isEmpty()) {
            throw new IllegalArgumentException("At least one EventSerializer delegate is required");
        }
        this.delegates = List.copyOf(delegates);
    }

    /**
     * Resolves a delegate serializer matching the given MIME content type.
     *
     * @param contentType MIME content type
     * @return matching serializer
     */
    public EventSerializer resolveByContentType(String contentType) {
        if (contentType != null && !contentType.isBlank()) {
            for (EventSerializer delegate : delegates) {
                if (delegate.supportsContentType(contentType)) {
                    return delegate;
                }
            }
        }
        throw new EventSerializationException("No EventSerializer registered for content type '" + contentType + "'");
    }

    /**
     * Resolves a delegate serializer matching the given payload class.
     *
     * @param payloadType Java class of the payload
     * @return matching serializer
     */
    public EventSerializer resolveByPayloadType(Class<?> payloadType) {
        Objects.requireNonNull(payloadType, "payloadType must not be null");
        for (EventSerializer delegate : delegates) {
            if (delegate.supportsPayload(payloadType)) {
                return delegate;
            }
        }
        throw new EventSerializationException("No EventSerializer registered for payload type " + payloadType.getName());
    }

    /**
     * Resolves the preferred structured format serializer for the given {@link CloudEvent},
     * choosing Protobuf structured format when {@code datacontenttype} is Protobuf and
     * defaulting to the first JSON-capable or primary delegate otherwise.
     *
     * @param event CloudEvent to serialize in structured mode
     * @return matching delegate serializer
     */
    public EventSerializer resolveStructuredSerializer(CloudEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        String dataContentType = event.getDataContentType();
        if (dataContentType != null && !dataContentType.isBlank()) {
            for (EventSerializer delegate : delegates) {
                if (delegate.supportsContentType(dataContentType)) {
                    return delegate;
                }
            }
        }
        return delegates.stream()
                .filter(d -> d.supportsContentType(JsonEventSerializer.STRUCTURED_CONTENT_TYPE))
                .findFirst()
                .orElse(delegates.getFirst());
    }

    @Override
    public String dataContentTypeFor(Class<?> payloadType) {
        return resolveByPayloadType(payloadType).dataContentType();
    }

    @Override
    public boolean supportsPayload(Class<?> payloadType) {
        return delegates.stream().anyMatch(d -> d.supportsPayload(payloadType));
    }

    @Override
    public boolean supportsContentType(String contentType) {
        return delegates.stream().anyMatch(d -> d.supportsContentType(contentType));
    }

    @Override
    public String dataContentType() {
        return delegates.getFirst().dataContentType();
    }

    @Override
    public String structuredContentType() {
        return delegates.getFirst().structuredContentType();
    }

    @Override
    public CloudEventData serializeData(Object payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        return resolveByPayloadType(payload.getClass()).serializeData(payload);
    }

    @Override
    public <T> T deserializeData(CloudEvent event, Class<T> targetType) {
        Objects.requireNonNull(event, "event must not be null");
        Objects.requireNonNull(targetType, "targetType must not be null");

        String contentType = event.getDataContentType();
        if (contentType != null && !contentType.isBlank()) {
            for (EventSerializer delegate : delegates) {
                if (delegate.supportsContentType(contentType) && delegate.supportsPayload(targetType)) {
                    return delegate.deserializeData(event, targetType);
                }
            }
        }
        return resolveByPayloadType(targetType).deserializeData(event, targetType);
    }

    @Override
    public byte[] serializeStructured(CloudEvent event) {
        return resolveStructuredSerializer(event).serializeStructured(event);
    }

    @Override
    public CloudEvent deserializeStructured(byte[] bytes) {
        return delegates.getFirst().deserializeStructured(bytes);
    }

    /**
     * Deserializes structured CloudEvent bytes using the serializer matching {@code contentType}.
     *
     * @param bytes       structured wire bytes
     * @param contentType structured MIME type (e.g. {@code application/cloudevents+json}
     *                    or {@code application/cloudevents+protobuf})
     * @return decoded CloudEvent
     */
    public CloudEvent deserializeStructured(byte[] bytes, String contentType) {
        return resolveByContentType(contentType).deserializeStructured(bytes);
    }

    @Override
    public Optional<URI> resolveDataSchema(Object payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        return resolveByPayloadType(payload.getClass()).resolveDataSchema(payload);
    }

    /**
     * Returns an unmodifiable view of the configured serializer delegates.
     */
    public List<EventSerializer> delegates() {
        return delegates;
    }
}
