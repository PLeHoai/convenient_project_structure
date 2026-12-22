package com.convpack.eventbus.v2.serializer;

import com.convpack.eventbus.v2.api.CvpCloudEventFactory;
import com.convpack.eventbus.v2.api.EventSerializer;
import com.convpack.eventbus.v2.api.exception.CvpEventSerializationException;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;

import java.net.URI;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Thread-safe delegating {@link EventSerializer} routing between Protobuf, JSON, and custom serializers.
 */
public final class CompositeEventSerializer implements EventSerializer, CvpCloudEventFactory.PayloadContentTypeResolver {

    private final List<EventSerializer> delegates;

    public CompositeEventSerializer(List<EventSerializer> delegates) {
        Objects.requireNonNull(delegates, "delegates must not be null");
        if (delegates.isEmpty()) {
            throw new IllegalArgumentException("At least one EventSerializer delegate is required");
        }
        this.delegates = List.copyOf(delegates);
    }

    public EventSerializer resolveByContentType(String contentType) {
        if (contentType != null && !contentType.isBlank()) {
            for (EventSerializer delegate : delegates) {
                if (delegate.supportsContentType(contentType)) {
                    return delegate;
                }
            }
        }
        throw new CvpEventSerializationException("No EventSerializer registered for content type '" + contentType + "'");
    }

    public EventSerializer resolveByPayloadType(Class<?> payloadType) {
        Objects.requireNonNull(payloadType, "payloadType must not be null");
        for (EventSerializer delegate : delegates) {
            if (delegate.supportsPayload(payloadType)) {
                return delegate;
            }
        }
        throw new CvpEventSerializationException("No EventSerializer registered for payload type " + payloadType.getName());
    }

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

    public CloudEvent deserializeStructured(byte[] bytes, String contentType) {
        return resolveByContentType(contentType).deserializeStructured(bytes);
    }

    @Override
    public Optional<URI> resolveDataSchema(Object payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        return resolveByPayloadType(payload.getClass()).resolveDataSchema(payload);
    }

    public List<EventSerializer> delegates() {
        return delegates;
    }
}
