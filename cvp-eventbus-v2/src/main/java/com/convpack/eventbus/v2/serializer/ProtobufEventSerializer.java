package com.convpack.eventbus.v2.serializer;

import com.convpack.eventbus.v2.api.EventSerializer;
import com.convpack.eventbus.v2.api.exception.CvpEventSerializationException;
import com.convpack.proto.ProtoCodec;
import com.convpack.proto.ProtoSchemaResolver;
import com.convpack.proto.ProtoSerializationException;
import com.google.protobuf.MessageLite;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import io.cloudevents.core.data.BytesCloudEventData;
import io.cloudevents.core.format.EventFormat;
import io.cloudevents.protobuf.ProtobufFormat;

import java.net.URI;
import java.util.Objects;
import java.util.Optional;

/**
 * Protobuf {@link EventSerializer} reusing {@code cvp-proto}'s {@link ProtoCodec}
 * (backed by cached {@code Parser<?>} registry) and {@link ProtoSchemaResolver}.
 *
 * <p>Supports Binary Mode ({@code application/protobuf}) with automatic {@code dataschema}
 * URI resolution and Structured Mode ({@code application/cloudevents+protobuf}).
 * Malformed Protobuf bytes always throw {@link CvpEventSerializationException} (non-retryable poison pill).
 */
public final class ProtobufEventSerializer implements EventSerializer {

    public static final String DATA_CONTENT_TYPE = "application/protobuf";
    public static final String ALT_DATA_CONTENT_TYPE = "application/x-protobuf";
    public static final String STRUCTURED_CONTENT_TYPE = "application/cloudevents+protobuf";

    private final ProtoCodec protoCodec;
    private final ProtoSchemaResolver schemaResolver;
    private final EventFormat structuredFormat;

    public ProtobufEventSerializer() {
        this(new ProtoCodec(), ProtoSchemaResolver.getDefault());
    }

    public ProtobufEventSerializer(ProtoCodec protoCodec, ProtoSchemaResolver schemaResolver) {
        this.protoCodec = Objects.requireNonNull(protoCodec, "protoCodec must not be null");
        this.schemaResolver = Objects.requireNonNull(schemaResolver, "schemaResolver must not be null");
        this.structuredFormat = new ProtobufFormat();
    }

    @Override
    public boolean supportsPayload(Class<?> payloadType) {
        Objects.requireNonNull(payloadType, "payloadType must not be null");
        return MessageLite.class.isAssignableFrom(payloadType);
    }

    @Override
    public boolean supportsContentType(String contentType) {
        if (contentType == null || contentType.isBlank()) {
            return false;
        }
        String normalized = JsonEventSerializer.normalizeMediaType(contentType);
        return normalized.equals(DATA_CONTENT_TYPE)
                || normalized.equals(ALT_DATA_CONTENT_TYPE)
                || normalized.equals(STRUCTURED_CONTENT_TYPE)
                || normalized.endsWith("+protobuf");
    }

    @Override
    public String dataContentType() {
        return DATA_CONTENT_TYPE;
    }

    @Override
    public String structuredContentType() {
        return STRUCTURED_CONTENT_TYPE;
    }

    @Override
    public CloudEventData serializeData(Object payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        if (!(payload instanceof MessageLite messageLite)) {
            throw new CvpEventSerializationException(
                    "ProtobufEventSerializer requires a Protobuf MessageLite payload, got " + payload.getClass().getName());
        }
        try {
            return BytesCloudEventData.wrap(protoCodec.toBytes(messageLite));
        } catch (ProtoSerializationException protoEx) {
            throw new CvpEventSerializationException(
                    "Failed to serialize Protobuf payload of type " + payload.getClass().getName(), protoEx);
        }
        catch (RuntimeException rEx)
        {
            throw new CvpEventSerializationException(
                    "Failed to serialize payload: runtime exception " + payload.getClass().getName(), rEx);
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T deserializeData(CloudEvent event, Class<T> targetType) {
        Objects.requireNonNull(event, "event must not be null");
        Objects.requireNonNull(targetType, "targetType must not be null");
        if (!MessageLite.class.isAssignableFrom(targetType)) {
            throw new CvpEventSerializationException(
                    "Target type " + targetType.getName() + " does not implement Protobuf MessageLite");
        }
        CloudEventData data = event.getData();
        if (data == null) {
            throw new CvpEventSerializationException(
                    "CloudEvent '" + event.getId() + "' has no data payload for Protobuf type " + targetType.getName());
        }
        try {
            Class<? extends MessageLite> protoClass = (Class<? extends MessageLite>) targetType;
            return (T) protoCodec.fromBytes(data.toBytes(), protoClass);
        } catch (ProtoSerializationException protoEx) {
            throw new CvpEventSerializationException(
                    "Failed to deserialize Protobuf CloudEvent '" + event.getId() + "' into " + targetType.getName(), protoEx);
        }
        catch (RuntimeException rEx)
        {
            throw new CvpEventSerializationException(
                    "Failed to deserialize Protobuf payload: runtime exception " + event.getId(), rEx);
        }
    }

    @Override
    public byte[] serializeStructured(CloudEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        try {
            return structuredFormat.serialize(event);
        } catch (RuntimeException ex) {
            throw new CvpEventSerializationException(
                    "Failed to serialize CloudEvent '" + event.getId() + "' in structured Protobuf mode", ex);
        }
    }

    @Override
    public CloudEvent deserializeStructured(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes must not be null");
        try {
            return structuredFormat.deserialize(bytes);
        } catch (RuntimeException ex) {
            throw new CvpEventSerializationException("Failed to deserialize structured Protobuf CloudEvent", ex);
        }
    }

    @Override
    public Optional<URI> resolveDataSchema(Object payload) {
        if (payload instanceof MessageLite messageLite) {
            return schemaResolver.resolveDataSchemaUri(messageLite);
        }
        return Optional.empty();
    }
}
