package com.convpack.eventbus.v2.broker.nats;

import com.convpack.eventbus.v2.api.CvpCloudEventFactory;
import com.convpack.eventbus.v2.api.CvpContentMode;
import com.convpack.eventbus.v2.api.RawEvent;
import com.convpack.eventbus.v2.api.exception.CvpEventSerializationException;
import com.convpack.eventbus.v2.serializer.CompositeEventSerializer;
import com.convpack.eventbus.v2.serializer.JsonEventSerializer;
import com.convpack.eventbus.v2.serializer.ProtobufEventSerializer;
import com.convpack.proto.event.OrderCreatedEvent;
import com.convpack.proto.event.OrderItem;
import io.cloudevents.CloudEvent;
import io.nats.client.impl.NatsMessage;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NatsCloudEventCodecAndSerializerTest {

    record JsonOrder(String orderId, long totalCents) {
    }

    private final CompositeEventSerializer serializer = new CompositeEventSerializer(
            List.of(new ProtobufEventSerializer(), new JsonEventSerializer()));
    private final CvpCloudEventFactory factory = new CvpCloudEventFactory(URI.create("urn:convpack:test"), serializer);
    private final NatsCloudEventCodec codec = new NatsCloudEventCodec(serializer);

    @Test
    void binaryAndStructuredProtobufRoundTripUsingRootProtoSchema() {
        OrderCreatedEvent protoPayload = OrderCreatedEvent.newBuilder()
                .setOrderId("ord-900")
                .setCustomerId("cust-7")
                .setTotalAmountCents(2500L)
                .setCurrency("USD")
                .addItems(OrderItem.newBuilder().setSku("SKU-1").setQuantity(2).setUnitPriceCents(1250L).build())
                .build();

        CloudEvent event = factory.create(
                "com.convpack.order.created.v1",
                "ord-900",
                protoPayload,
                Map.of(CvpCloudEventFactory.EXT_CORRELATION_ID, "corr-1")
        );

        NatsMessage binaryMsg = codec.encode("cvp.orders.created", event, CvpContentMode.BINARY);
        CloudEvent decodedBinary = codec.decode(binaryMsg);
        OrderCreatedEvent parsedBinary = serializer.deserializeData(decodedBinary, OrderCreatedEvent.class);

        assertThat(parsedBinary).isEqualTo(protoPayload);
        assertThat(decodedBinary.getExtension(CvpCloudEventFactory.EXT_CORRELATION_ID)).isEqualTo("corr-1");

        NatsMessage structuredMsg = codec.encode("cvp.orders.created", event, CvpContentMode.STRUCTURED);
        CloudEvent decodedStructured = codec.decode(structuredMsg);
        OrderCreatedEvent parsedStructured = serializer.deserializeData(decodedStructured, OrderCreatedEvent.class);

        assertThat(parsedStructured).isEqualTo(protoPayload);
    }

    @Test
    void jsonBinaryAndStructuredRoundTrip() {
        JsonOrder order = new JsonOrder("ord-json-1", 4999L);
        CloudEvent event = factory.create("com.convpack.order.created.v1", order);

        CloudEvent decodedBinary = codec.decode(codec.encode("cvp.orders.json", event, CvpContentMode.BINARY));
        assertThat(serializer.deserializeData(decodedBinary, JsonOrder.class)).isEqualTo(order);

        CloudEvent decodedStructured = codec.decode(codec.encode("cvp.orders.json", event, CvpContentMode.STRUCTURED));
        assertThat(serializer.deserializeData(decodedStructured, JsonOrder.class)).isEqualTo(order);
    }

    @Test
    void rawEventEncodeDecodePreservesEventIdAndBytes() {
        RawEvent original = new RawEvent("raw-42", "hello-binary".getBytes(StandardCharsets.UTF_8));
        NatsMessage wire = codec.encodeRaw("cvp.telemetry.raw", original);
        RawEvent decoded = codec.decodeRaw(wire);

        assertThat(decoded).isEqualTo(original);
        assertThat(decoded.eventId()).isEqualTo("raw-42");
        assertThat(new String(decoded.data(), StandardCharsets.UTF_8)).isEqualTo("hello-binary");
    }

    @Test
    void missingCloudEventsHeadersThrowsCvpEventSerializationException() {
        NatsMessage malformed = NatsMessage.builder()
                .subject("cvp.orders.created")
                .data("not-a-cloudevent".getBytes(StandardCharsets.UTF_8))
                .build();

        assertThatThrownBy(() -> codec.decode(malformed))
                .isInstanceOf(CvpEventSerializationException.class);
    }
}
