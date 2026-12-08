package com.convpack.eventbus.broker.nats;

import com.convpack.eventbus.api.ContentMode;
import com.convpack.eventbus.api.EventSerializer;
import com.convpack.eventbus.api.exception.EventSerializationException;
import com.convpack.eventbus.serializer.CompositeEventSerializer;
import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.core.data.BytesCloudEventData;
import io.nats.client.Message;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * CloudEvents v1.0 NATS protocol binding supporting both Binary Content Mode (default)
 * and Structured Content Mode.
 *
 * <ul>
 *   <li><b>Binary Mode</b>: CloudEvents context attributes and extensions are stored in NATS
 *       headers prefixed with {@code ce-} (e.g. {@code ce-specversion}, {@code ce-id},
 *       {@code ce-source}, {@code ce-type}, {@code ce-time}, {@code ce-subject},
 *       {@code ce-dataschema}, {@code ce-correlationid}, {@code ce-traceparent});
 *       {@code datacontenttype} is stored in {@code Content-Type}; domain payload bytes are
 *       stored directly in the NATS message body.</li>
 *   <li><b>Structured Mode</b>: {@code Content-Type} is set to {@code application/cloudevents+json}
 *       or {@code application/cloudevents+protobuf}, and the full serialized CloudEvent envelope
 *       is placed in the NATS message body.</li>
 * </ul>
 *
 * <p>Thread-safe and stateless.
 */
public final class NatsCloudEventCodec {

    public static final String HEADER_CONTENT_TYPE = "Content-Type";
    public static final String CE_HEADER_PREFIX = "ce-";
    public static final String CE_ALT_PREFIX = "ce_";
    public static final String STRUCTURED_PREFIX = "application/cloudevents+";

    private static final String HEADER_SPECVERSION = CE_HEADER_PREFIX + "specversion";
    private static final String HEADER_ID = CE_HEADER_PREFIX + "id";
    private static final String HEADER_SOURCE = CE_HEADER_PREFIX + "source";
    private static final String HEADER_TYPE = CE_HEADER_PREFIX + "type";
    private static final String HEADER_TIME = CE_HEADER_PREFIX + "time";
    private static final String HEADER_SUBJECT = CE_HEADER_PREFIX + "subject";
    private static final String HEADER_DATASCHEMA = CE_HEADER_PREFIX + "dataschema";

    private final EventSerializer serializer;

    public NatsCloudEventCodec(EventSerializer serializer) {
        this.serializer = Objects.requireNonNull(serializer, "serializer must not be null");
    }

    /**
     * Encodes a {@link CloudEvent} into a {@link NatsMessage} for the given NATS subject and {@link ContentMode}.
     *
     * @param natsSubject concrete NATS destination subject
     * @param event       CloudEvent v1.0 instance
     * @param contentMode Binary or Structured wire mode
     * @return ready-to-publish {@link NatsMessage}
     */
    public NatsMessage encode(String natsSubject, CloudEvent event, ContentMode contentMode) {
        Objects.requireNonNull(natsSubject, "natsSubject must not be null");
        Objects.requireNonNull(event, "event must not be null");
        Objects.requireNonNull(contentMode, "contentMode must not be null");

        return switch (contentMode) {
            case BINARY -> encodeBinary(natsSubject, event);
            case STRUCTURED -> encodeStructured(natsSubject, event);
        };
    }

    /**
     * Decodes a NATS {@link Message} into a CloudEvents v1.0 {@link CloudEvent}, automatically
     * detecting Structured vs. Binary Content Mode from the {@code Content-Type} header.
     *
     * @param message inbound NATS message
     * @return decoded {@link CloudEvent}
     * @throws EventSerializationException if required CloudEvents attributes are missing or wire bytes are corrupt
     */
    public CloudEvent decode(Message message) {
        Objects.requireNonNull(message, "message must not be null");
        Headers headers = message.getHeaders();
        byte[] body = message.getData();

        String contentType = findHeaderIgnoreCase(headers, HEADER_CONTENT_TYPE);
        if (contentType != null && contentType.toLowerCase(Locale.ROOT).startsWith(STRUCTURED_PREFIX)) {
            return decodeStructured(body, contentType);
        }
        return decodeBinary(headers, body, contentType);
    }

    private NatsMessage encodeBinary(String natsSubject, CloudEvent event) {
        Headers headers = new Headers();
        headers.put(HEADER_SPECVERSION, event.getSpecVersion().toString());
        headers.put(HEADER_ID, event.getId());
        headers.put(HEADER_SOURCE, event.getSource().toString());
        headers.put(HEADER_TYPE, event.getType());

        if (event.getTime() != null) {
            headers.put(HEADER_TIME, event.getTime().toString());
        }
        if (event.getSubject() != null && !event.getSubject().isBlank()) {
            headers.put(HEADER_SUBJECT, event.getSubject());
        }
        if (event.getDataSchema() != null) {
            headers.put(HEADER_DATASCHEMA, event.getDataSchema().toString());
        }
        if (event.getDataContentType() != null && !event.getDataContentType().isBlank()) {
            headers.put(HEADER_CONTENT_TYPE, event.getDataContentType());
        }

        for (String extName : event.getExtensionNames()) {
            Object extVal = event.getExtension(extName);
            if (extVal != null) {
                headers.put(CE_HEADER_PREFIX + extName, extVal.toString());
            }
        }

        CloudEventData data = event.getData();
        byte[] payload = data != null ? data.toBytes() : new byte[0];

        return NatsMessage.builder()
                .subject(natsSubject)
                .headers(headers)
                .data(payload)
                .build();
    }

    private NatsMessage encodeStructured(String natsSubject, CloudEvent event) {
        String structuredContentType;
        byte[] payload;
        if (serializer instanceof CompositeEventSerializer composite) {
            EventSerializer resolved = composite.resolveStructuredSerializer(event);
            structuredContentType = resolved.structuredContentType();
            payload = resolved.serializeStructured(event);
        } else {
            structuredContentType = serializer.structuredContentType();
            payload = serializer.serializeStructured(event);
        }

        Headers headers = new Headers();
        headers.put(HEADER_CONTENT_TYPE, structuredContentType);

        return NatsMessage.builder()
                .subject(natsSubject)
                .headers(headers)
                .data(payload)
                .build();
    }

    private CloudEvent decodeStructured(byte[] body, String contentType) {
        if (body == null || body.length == 0) {
            throw new EventSerializationException("Structured CloudEvent message has an empty body");
        }
        if (serializer instanceof CompositeEventSerializer composite) {
            return composite.deserializeStructured(body, contentType);
        }
        return serializer.deserializeStructured(body);
    }

    private CloudEvent decodeBinary(Headers headers, byte[] body, String contentType) {
        if (headers == null || headers.isEmpty()) {
            throw new EventSerializationException("Binary-mode NATS message is missing CloudEvents headers");
        }

        String id = getCeAttribute(headers, "id");
        String source = getCeAttribute(headers, "source");
        String type = getCeAttribute(headers, "type");
        String specversion = getCeAttribute(headers, "specversion");

        if (id == null || source == null || type == null) {
            throw new EventSerializationException(
                    "Missing required CloudEvents v1.0 attributes (id=" + id + ", source=" + source + ", type=" + type + ")");
        }
        if (specversion != null && !"1.0".equals(specversion)) {
            throw new EventSerializationException("Unsupported CloudEvents specversion: " + specversion);
        }

        try {
            CloudEventBuilder builder = CloudEventBuilder.v1()
                    .withId(id)
                    .withSource(URI.create(source))
                    .withType(type);

            String time = getCeAttribute(headers, "time");
            if (time != null && !time.isBlank()) {
                builder.withTime(OffsetDateTime.parse(time));
            }
            String subject = getCeAttribute(headers, "subject");
            if (subject != null && !subject.isBlank()) {
                builder.withSubject(subject);
            }
            String dataSchema = getCeAttribute(headers, "dataschema");
            if (dataSchema != null && !dataSchema.isBlank()) {
                builder.withDataSchema(URI.create(dataSchema));
            }
            if (contentType != null && !contentType.isBlank()) {
                builder.withDataContentType(contentType);
            }
            if (body != null && body.length > 0) {
                builder.withData(BytesCloudEventData.wrap(body));
            }

            // Copy all custom ce-* / ce_* extension attributes
            for (String key : headers.keySet()) {
                String lower = key.toLowerCase(Locale.ROOT);
                String attrName = null;
                if (lower.startsWith(CE_HEADER_PREFIX)) {
                    attrName = lower.substring(CE_HEADER_PREFIX.length());
                } else if (lower.startsWith(CE_ALT_PREFIX)) {
                    attrName = lower.substring(CE_ALT_PREFIX.length());
                }
                if (attrName != null && !isStandardAttribute(attrName)) {
                    String value = headers.getFirst(key);
                    if (value != null) {
                        builder.withExtension(attrName, value);
                    }
                }
            }

            return builder.build();
        } catch (RuntimeException ex) {
            throw new EventSerializationException("Failed to decode binary CloudEvent from NATS message", ex);
        }
    }

    private static boolean isStandardAttribute(String attrName) {
        return switch (attrName) {
            case "specversion", "id", "source", "type", "time", "subject", "dataschema", "datacontenttype" -> true;
            default -> false;
        };
    }

    private static String getCeAttribute(Headers headers, String attrName) {
        String value = findHeaderIgnoreCase(headers, CE_HEADER_PREFIX + attrName);
        if (value != null) {
            return value;
        }
        return findHeaderIgnoreCase(headers, CE_ALT_PREFIX + attrName);
    }

    private static String findHeaderIgnoreCase(Headers headers, String name) {
        if (headers == null) {
            return null;
        }
        String direct = headers.getFirst(name);
        if (direct != null) {
            return direct;
        }
        for (String key : headers.keySet()) {
            if (key.equalsIgnoreCase(name)) {
                List<String> values = headers.get(key);
                if (values != null && !values.isEmpty()) {
                    return values.getFirst();
                }
            }
        }
        return null;
    }
}
