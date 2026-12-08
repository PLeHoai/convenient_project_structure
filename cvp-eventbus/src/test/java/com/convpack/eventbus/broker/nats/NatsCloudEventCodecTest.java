package com.convpack.eventbus.broker.nats;

import com.convpack.eventbus.api.CloudEventFactory;
import com.convpack.eventbus.api.ContentMode;
import com.convpack.eventbus.api.exception.EventSerializationException;
import com.convpack.eventbus.serializer.CompositeEventSerializer;
import com.convpack.eventbus.serializer.JsonEventSerializer;
import com.convpack.eventbus.serializer.ProtobufEventSerializer;
import com.convpack.proto.event.OrderCancelledEvent;
import io.cloudevents.CloudEvent;
import io.nats.client.impl.NatsMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NatsCloudEventCodecTest {

    private CompositeEventSerializer serializer;
    private CloudEventFactory factory;
    private NatsCloudEventCodec codec;

    @BeforeEach
    void setUp() {
        serializer = new CompositeEventSerializer(List.of(
                new ProtobufEventSerializer(),
                new JsonEventSerializer()
        ));
        factory = new CloudEventFactory(URI.create("urn:convpack:order-service"), serializer);
        codec = new NatsCloudEventCodec(serializer);
    }

    @Test
    void shouldRoundTripBinaryModeWithCeHeadersAndExtensions() {
        OrderCancelledEvent proto = OrderCancelledEvent.newBuilder()
                .setOrderId("ord-404")
                .setReason("customer_requested")
                .setCancelledAtEpochMillis(1_735_200_000_000L)
                .build();

        CloudEvent original = factory.create(
                "com.convpack.orders.cancelled.v1",
                "order/ord-404",
                proto,
                Map.of(
                        CloudEventFactory.EXT_CORRELATION_ID, "corr-999",
                        CloudEventFactory.EXT_TRACEPARENT, "00-aaaabbbbccccdddd1111222233334444-1122334455667788-01"
                )
        );

        NatsMessage natsMessage = codec.encode("cvp.orders.cancelled", original, ContentMode.BINARY);

        assertThat(natsMessage.getHeaders().getFirst("ce-specversion")).isEqualTo("1.0");
        assertThat(natsMessage.getHeaders().getFirst("ce-id")).isEqualTo(original.getId());
        assertThat(natsMessage.getHeaders().getFirst("ce-type")).isEqualTo("com.convpack.orders.cancelled.v1");
        assertThat(natsMessage.getHeaders().getFirst("ce-correlationid")).isEqualTo("corr-999");
        assertThat(natsMessage.getHeaders().getFirst("Content-Type")).isEqualTo(ProtobufEventSerializer.DATA_CONTENT_TYPE);

        CloudEvent decoded = codec.decode(natsMessage);
        OrderCancelledEvent decodedProto = serializer.deserializeData(decoded, OrderCancelledEvent.class);

        assertThat(decoded.getId()).isEqualTo(original.getId());
        assertThat(decoded.getSource()).isEqualTo(original.getSource());
        assertThat(decoded.getDataSchema()).isEqualTo(original.getDataSchema());
        assertThat(decoded.getExtension(CloudEventFactory.EXT_CORRELATION_ID)).isEqualTo("corr-999");
        assertThat(decodedProto).isEqualTo(proto);
    }

    @Test
    void shouldRoundTripStructuredModeProtobuf() {
        OrderCancelledEvent proto = OrderCancelledEvent.newBuilder()
                .setOrderId("ord-505")
                .setReason("out_of_stock")
                .setCancelledAtEpochMillis(1_735_300_000_000L)
                .build();

        CloudEvent original = factory.create("com.convpack.orders.cancelled.v1", proto);
        NatsMessage natsMessage = codec.encode("cvp.orders.cancelled", original, ContentMode.STRUCTURED);

        assertThat(natsMessage.getHeaders().getFirst("Content-Type"))
                .isEqualTo(ProtobufEventSerializer.STRUCTURED_CONTENT_TYPE);

        CloudEvent decoded = codec.decode(natsMessage);
        assertThat(decoded.getId()).isEqualTo(original.getId());
        assertThat(serializer.deserializeData(decoded, OrderCancelledEvent.class)).isEqualTo(proto);
    }

    @Test
    void shouldFailDecodingBinaryMessageMissingRequiredHeaders() {
        NatsMessage bareMessage = NatsMessage.builder()
                .subject("cvp.orders.cancelled")
                .data("hello".getBytes())
                .build();

        assertThatThrownBy(() -> codec.decode(bareMessage))
                .isInstanceOf(EventSerializationException.class);
    }
}
