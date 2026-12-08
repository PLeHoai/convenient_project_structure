package com.convpack.eventbus.serializer;

import com.convpack.eventbus.api.EventSerializer;
import com.convpack.eventbus.api.exception.EventSerializationException;
import com.google.protobuf.MessageLite;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import io.cloudevents.core.data.BytesCloudEventData;
import io.cloudevents.core.format.EventFormat;
import io.cloudevents.jackson3.JsonFormat;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.util.Locale;
import java.util.Objects;

/**
 * Jackson 3-backed {@link EventSerializer} supporting POJOs and Java {@code record}s
 * in both Binary Mode ({@code application/json}) and Structured Mode
 * ({@code application/cloudevents+json}).
 *
 * <p>Thread-safe (Jackson 3 {@link ObjectMapper}/{@link JsonMapper} is strictly immutable).
 */
public final class JsonEventSerializer implements EventSerializer {

    public static final String DATA_CONTENT_TYPE = "application/json";
    public static final String STRUCTURED_CONTENT_TYPE = "application/cloudevents+json";

    private final ObjectMapper objectMapper;
    private final EventFormat structuredFormat;

    /**
     * Creates a serializer with a default immutable Jackson 3 {@link JsonMapper}.
     */
    public JsonEventSerializer() {
        this(JsonMapper.builder().build());
    }

    /**
     * Creates a serializer backed by the provided Jackson 3 {@link ObjectMapper}.
     *
     * @param objectMapper immutable Jackson 3 mapper
     */
    public JsonEventSerializer(ObjectMapper objectMapper) {
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.structuredFormat = new JsonFormat();
    }

    @Override
    public boolean supportsPayload(Class<?> payloadType) {
        Objects.requireNonNull(payloadType, "payloadType must not be null");
        return !MessageLite.class.isAssignableFrom(payloadType);
    }

    @Override
    public boolean supportsContentType(String contentType) {
        if (contentType == null || contentType.isBlank()) {
            return false;
        }
        String normalized = normalizeMediaType(contentType);
        return normalized.equals(DATA_CONTENT_TYPE)
                || normalized.equals(STRUCTURED_CONTENT_TYPE)
                || normalized.endsWith("+json");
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
        try {
            byte[] bytes = objectMapper.writeValueAsBytes(payload);
            return BytesCloudEventData.wrap(bytes);
        } catch (JacksonException ex) {
            throw new EventSerializationException(
                    "Failed to serialize JSON payload of type " + payload.getClass().getName(), ex);
        }
    }

    @Override
    public <T> T deserializeData(CloudEvent event, Class<T> targetType) {
        Objects.requireNonNull(event, "event must not be null");
        Objects.requireNonNull(targetType, "targetType must not be null");
        CloudEventData data = event.getData();
        if (data == null) {
            throw new EventSerializationException(
                    "CloudEvent '" + event.getId() + "' has no data payload for target type " + targetType.getName());
        }
        try {
            byte[] bytes = data.toBytes();
            return objectMapper.readValue(bytes, targetType);
        } catch (JacksonException | RuntimeException ex) {
            throw new EventSerializationException(
                    "Failed to deserialize JSON CloudEvent '" + event.getId() + "' into " + targetType.getName(), ex);
        }
    }

    @Override
    public byte[] serializeStructured(CloudEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        try {
            return structuredFormat.serialize(event);
        } catch (RuntimeException ex) {
            throw new EventSerializationException(
                    "Failed to serialize CloudEvent '" + event.getId() + "' in structured JSON mode", ex);
        }
    }

    @Override
    public CloudEvent deserializeStructured(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes must not be null");
        try {
            return structuredFormat.deserialize(bytes);
        } catch (RuntimeException ex) {
            throw new EventSerializationException(
                    "Failed to deserialize structured JSON CloudEvent", ex);
        }
    }

    static String normalizeMediaType(String contentType) {
        int semicolonIdx = contentType.indexOf(';');
        String base = semicolonIdx >= 0 ? contentType.substring(0, semicolonIdx) : contentType;
        return base.trim().toLowerCase(Locale.ROOT);
    }
}
