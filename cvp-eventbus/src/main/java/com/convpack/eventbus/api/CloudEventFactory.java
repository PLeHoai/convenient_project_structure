package com.convpack.eventbus.api;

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
public final class CloudEventFactory {

    public static final String EXT_CORRELATION_ID = "correlationid";
    public static final String EXT_TRACEPARENT = "traceparent";
    public static final String EXT_TENANT_ID = "tenantid";

    private final URI defaultSource;
    private final EventSerializer serializer;
    private final Supplier<String> idGenerator;
    private final Clock clock;

    /**
     * Creates a factory using UTC system clock and random UUIDs.
     *
     * @param defaultSource default CloudEvents {@code source} URI (e.g. {@code urn:convpack:order-service})
     * @param serializer    serializer used to encode domain payloads
     */
    public CloudEventFactory(URI defaultSource, EventSerializer serializer) {
        this(defaultSource, serializer, () -> UUID.randomUUID().toString(), Clock.systemUTC());
    }

    /**
     * Creates a factory with custom ID generator and clock (ideal for UUIDv7/ULID and deterministic tests).
     *
     * @param defaultSource default CloudEvents {@code source} URI
     * @param serializer    serializer used to encode domain payloads
     * @param idGenerator   supplier generating unique event IDs
     * @param clock         clock used to stamp {@code time}
     */
    public CloudEventFactory(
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

    /**
     * Builds a CloudEvent v1.0 from a domain payload using configured defaults.
     *
     * @param eventType CloudEvents {@code type} (e.g. {@code com.convpack.order.created.v1})
     * @param payload   domain object (POJO, record, or Protobuf message)
     * @return immutable {@link CloudEvent}
     */
    public CloudEvent create(String eventType, Object payload) {
        return create(eventType, null, payload, Map.of());
    }

    /**
     * Builds a CloudEvent v1.0 with an explicit {@code subject} and optional lowercase alphanumeric extensions.
     *
     * @param eventType  CloudEvents {@code type}
     * @param subject    optional CloudEvents {@code subject}
     * @param payload    domain object (may be {@code null} for signal-only events)
     * @param extensions optional CloudEvents extension attributes (lowercase alphanumeric keys)
     * @return immutable {@link CloudEvent}
     */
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

    /**
     * Returns a pre-populated v1 {@link CloudEventBuilder} with default {@code id}, {@code source}, and {@code time}.
     *
     * @param eventType CloudEvents {@code type}
     * @return pre-populated builder
     */
    public CloudEventBuilder newBuilder(String eventType) {
        Objects.requireNonNull(eventType, "eventType must not be null");
        return CloudEventBuilder.v1()
                .withId(idGenerator.get())
                .withSource(defaultSource)
                .withType(eventType)
                .withTime(OffsetDateTime.now(clock));
    }

    /**
     * Returns the configured default {@code source} URI.
     */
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
     * Optional capability implemented by composite serializers that select different
     * {@code datacontenttype} values per payload Java type (e.g. JSON vs. Protobuf).
     */
    public interface PayloadContentTypeResolver {
        String dataContentTypeFor(Class<?> payloadType);
    }
}
