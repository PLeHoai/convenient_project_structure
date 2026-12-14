package com.convpack.eventbus.v2.api;

import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import io.cloudevents.core.builder.CloudEventBuilder;

import java.net.URI;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Thread-safe factory for building CloudEvents v1.0 instances with consistent defaults
 * ({@code id}, {@code source}, {@code time}, {@code datacontenttype}, and optional {@code dataschema}).
 */
public final class CvpCloudEventFactory {

    public static final String EXT_CORRELATION_ID = "correlationid";
    public static final String EXT_TRACEPARENT = "traceparent";
    public static final String EXT_TENANT_ID = "tenantid";

    private final URI defaultSource;
    private final EventSerializer serializer;
    private final Supplier<String> idGenerator;
    private final Clock clock;

    public CvpCloudEventFactory(URI defaultSource, EventSerializer serializer) {
        this(defaultSource, serializer, () -> UUID.randomUUID().toString(), Clock.systemUTC());
    }

    public CvpCloudEventFactory(
            URI defaultSource,
            EventSerializer serializer,
            Supplier<String> idGenerator,
            Clock clock
    ) {
        this.defaultSource = Objects.requireNonNull(defaultSource, "defaultSource must not be null");
        this.serializer = Objects.requireNonNull(serializer, "serializer must not be null");
        this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public CloudEvent create(String eventType, Object payload) {
        return create(eventType, null, payload, Map.of());
    }

    public CloudEvent create(
            String eventType,
            String subject,
            Object payload,
            Map<String, String> extensions
    ) {
        Objects.requireNonNull(eventType, "eventType must not be null");
        if (eventType.isBlank()) {
            throw new IllegalArgumentException("eventType must not be blank");
        }
        Objects.requireNonNull(extensions, "extensions must not be null");

        CloudEventBuilder builder = CloudEventBuilder.v1()
                .withId(idGenerator.get())
                .withSource(defaultSource)
                .withType(eventType)
                .withTime(OffsetDateTime.now(clock));

        if (subject != null && !subject.isBlank()) {
            builder.withSubject(subject);
        }

        if (payload != null) {
            CloudEventData data = serializer.serializeData(payload);
            String contentType = resolvePayloadContentType(payload);
            builder.withDataContentType(contentType)
                    .withData(data);
            serializer.resolveDataSchema(payload).ifPresent(builder::withDataSchema);
        }

        for (Map.Entry<String, String> entry : extensions.entrySet()) {
            String key = validateExtensionName(entry.getKey());
            if (entry.getValue() != null) {
                builder.withExtension(key, entry.getValue());
            }
        }

        return builder.build();
    }

    public CloudEventBuilder newBuilder(String eventType) {
        Objects.requireNonNull(eventType, "eventType must not be null");
        return CloudEventBuilder.v1()
                .withId(idGenerator.get())
                .withSource(defaultSource)
                .withType(eventType)
                .withTime(OffsetDateTime.now(clock));
    }

    public URI defaultSource() {
        return defaultSource;
    }

    private String resolvePayloadContentType(Object payload) {
        if (serializer instanceof PayloadContentTypeResolver resolver) {
            return resolver.dataContentTypeFor(payload.getClass());
        }
        return serializer.dataContentType();
    }

    private static String validateExtensionName(String name) {
        Objects.requireNonNull(name, "CloudEvent extension name must not be null");
        if (!name.matches("[a-z0-9]{1,20}")) {
            throw new IllegalArgumentException(
                    "CloudEvent extension name must be 1-20 lowercase alphanumeric characters: '" + name + "'");
        }
        return name;
    }

    /**
     * Optional capability for composite serializers that resolve {@code datacontenttype} per payload type.
     */
    public interface PayloadContentTypeResolver {
        String dataContentTypeFor(Class<?> payloadType);
    }
}
