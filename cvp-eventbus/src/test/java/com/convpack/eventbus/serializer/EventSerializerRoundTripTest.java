package com.convpack.eventbus.serializer;

import com.convpack.eventbus.api.CloudEventFactory;
import com.convpack.eventbus.api.exception.EventSerializationException;
import com.convpack.eventbus.api.exception.NonRetryableEventException;
import com.convpack.proto.event.OrderCreatedEvent;
import com.convpack.proto.event.OrderItem;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.core.data.BytesCloudEventData;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventSerializerRoundTripTest {

    record InvoiceIssued(String invoiceId, long amountCents, String currency) {
    }

    private CompositeEventSerializer compositeSerializer;
    private CloudEventFactory cloudEventFactory;

    @BeforeEach
    void setUp() {
        compositeSerializer = new CompositeEventSerializer(List.of(
                new ProtobufEventSerializer(),
                new JsonEventSerializer()
        ));
        cloudEventFactory = new CloudEventFactory(
                URI.create("urn:convpack:billing-service"),
                compositeSerializer
        );
    }

    @Test
    void shouldRoundTripJsonRecordInBinaryAndStructuredModes() {
        InvoiceIssued payload = new InvoiceIssued("inv-900", 14500L, "USD");
        CloudEvent event = cloudEventFactory.create(
                "com.convpack.billing.invoice.issued.v1",
                "invoice/inv-900",
                payload,
                Map.of(
                        CloudEventFactory.EXT_CORRELATION_ID, "corr-123",
                        CloudEventFactory.EXT_TRACEPARENT, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                        CloudEventFactory.EXT_TENANT_ID, "tenant-a"
                )
        );

        assertThat(event.getDataContentType()).isEqualTo(JsonEventSerializer.DATA_CONTENT_TYPE);
        assertThat(event.getExtension(CloudEventFactory.EXT_CORRELATION_ID)).isEqualTo("corr-123");

        // Binary payload decode
        InvoiceIssued decodedBinary = compositeSerializer.deserializeData(event, InvoiceIssued.class);
        assertThat(decodedBinary).isEqualTo(payload);

        // Structured CloudEvents JSON round-trip
        byte[] structuredBytes = compositeSerializer.serializeStructured(event);
        CloudEvent decodedEnvelope = compositeSerializer.deserializeStructured(
                structuredBytes, JsonEventSerializer.STRUCTURED_CONTENT_TYPE);
        InvoiceIssued decodedStructured = compositeSerializer.deserializeData(decodedEnvelope, InvoiceIssued.class);

        assertThat(decodedEnvelope.getId()).isEqualTo(event.getId());
        assertThat(decodedEnvelope.getType()).isEqualTo(event.getType());
        assertThat(decodedEnvelope.getSubject()).isEqualTo("invoice/inv-900");
        assertThat(decodedEnvelope.getExtension(CloudEventFactory.EXT_TENANT_ID)).isEqualTo("tenant-a");
        assertThat(decodedStructured).isEqualTo(payload);
    }

    @Test
    void shouldRoundTripProtobufEventFromCvpProtoInBinaryAndStructuredModes() {
        OrderCreatedEvent payload = OrderCreatedEvent.newBuilder()
                .setOrderId("ord-777")
                .setCustomerId("cust-9")
                .setTotalAmountCents(9900L)
                .setCurrency("EUR")
                .addItems(OrderItem.newBuilder().setSku("BOOK-1").setQuantity(1).setUnitPriceCents(9900L).build())
                .setCreatedAtEpochMillis(1_735_111_222_333L)
                .build();

        CloudEvent event = cloudEventFactory.create(
                "com.convpack.orders.created.v1",
                "order/ord-777",
                payload,
                Map.of(CloudEventFactory.EXT_CORRELATION_ID, "corr-proto-1")
        );

        assertThat(event.getDataContentType()).isEqualTo(ProtobufEventSerializer.DATA_CONTENT_TYPE);
        assertThat(event.getDataSchema())
                .isEqualTo(URI.create("urn:protobuf:convpack.events.v1.OrderCreatedEvent"));

        // Binary decode
        OrderCreatedEvent decodedBinary = compositeSerializer.deserializeData(event, OrderCreatedEvent.class);
        assertThat(decodedBinary).isEqualTo(payload);

        // Structured CloudEvents Protobuf round-trip
        byte[] structuredBytes = compositeSerializer.serializeStructured(event);
        CloudEvent decodedEnvelope = compositeSerializer.deserializeStructured(
                structuredBytes, ProtobufEventSerializer.STRUCTURED_CONTENT_TYPE);
        OrderCreatedEvent decodedStructured = compositeSerializer.deserializeData(
                decodedEnvelope, OrderCreatedEvent.class);

        assertThat(decodedEnvelope.getId()).isEqualTo(event.getId());
        assertThat(decodedEnvelope.getDataSchema())
                .isEqualTo(URI.create("urn:protobuf:convpack.events.v1.OrderCreatedEvent"));
        assertThat(decodedStructured).isEqualTo(payload);
    }

    @Test
    void shouldTreatMalformedJsonAndProtobufAsNonRetryablePoisonPills() {
        CloudEvent corruptJson = CloudEventBuilder.v1()
                .withId("bad-json-1")
                .withSource(URI.create("urn:test"))
                .withType("com.convpack.test")
                .withDataContentType(JsonEventSerializer.DATA_CONTENT_TYPE)
                .withData(BytesCloudEventData.wrap("{not-valid-json".getBytes(StandardCharsets.UTF_8)))
                .build();

        assertThatThrownBy(() -> compositeSerializer.deserializeData(corruptJson, InvoiceIssued.class))
                .isInstanceOf(EventSerializationException.class)
                .isInstanceOf(NonRetryableEventException.class);

        CloudEvent corruptProto = CloudEventBuilder.v1()
                .withId("bad-proto-1")
                .withSource(URI.create("urn:test"))
                .withType("com.convpack.test")
                .withDataContentType(ProtobufEventSerializer.DATA_CONTENT_TYPE)
                .withData(BytesCloudEventData.wrap(new byte[]{(byte) 0xFF, (byte) 0xFF, (byte) 0x80}))
                .build();

        assertThatThrownBy(() -> compositeSerializer.deserializeData(corruptProto, OrderCreatedEvent.class))
                .isInstanceOf(EventSerializationException.class)
                .isInstanceOf(NonRetryableEventException.class);
    }
}
