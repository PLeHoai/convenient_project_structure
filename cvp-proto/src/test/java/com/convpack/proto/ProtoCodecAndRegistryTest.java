package com.convpack.proto;

import com.convpack.proto.event.OrderCreatedEvent;
import com.convpack.proto.event.OrderItem;
import com.google.protobuf.Parser;
import org.junit.jupiter.api.Test;

import java.net.URI;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtoCodecAndRegistryTest {

    @Test
    void shouldCacheParserAndRoundTripGeneratedOrderEvent() {
        ProtoParserRegistry registry = new ProtoParserRegistry();
        ProtoCodec codec = new ProtoCodec(registry);

        OrderCreatedEvent original = OrderCreatedEvent.newBuilder()
                .setOrderId("ord-1001")
                .setCustomerId("cust-42")
                .setTotalAmountCents(2599L)
                .setCurrency("USD")
                .addItems(OrderItem.newBuilder()
                        .setSku("SKU-ABC")
                        .setQuantity(2)
                        .setUnitPriceCents(1299L)
                        .build())
                .setCreatedAtEpochMillis(1_735_000_000_000L)
                .build();

        byte[] wireBytes = codec.toBytes(original);
        OrderCreatedEvent decoded = codec.fromBytes(wireBytes, OrderCreatedEvent.class);

        assertThat(decoded).isEqualTo(original);
        assertThat(registry.isCached(OrderCreatedEvent.class)).isTrue();

        Parser<OrderCreatedEvent> first = registry.getParser(OrderCreatedEvent.class);
        Parser<OrderCreatedEvent> second = registry.getParser(OrderCreatedEvent.class);
        assertThat(first).isSameAs(second);
    }

    @Test
    void shouldResolveDescriptorFullNameAndDataSchemaUri() {
        ProtoSchemaResolver resolver = new ProtoSchemaResolver();

        assertThat(resolver.resolveFullName(OrderCreatedEvent.class))
                .contains("convpack.events.v1.OrderCreatedEvent");
        assertThat(resolver.resolveDataSchemaUri(OrderCreatedEvent.class))
                .contains(URI.create("urn:protobuf:convpack.events.v1.OrderCreatedEvent"));
    }

    @Test
    void shouldThrowProtoSerializationExceptionOnCorruptBytes() {
        ProtoCodec codec = new ProtoCodec();
        byte[] garbage = new byte[]{(byte) 0xFF, (byte) 0xFF, (byte) 0x00, (byte) 0x80};

        assertThatThrownBy(() -> codec.fromBytes(garbage, OrderCreatedEvent.class))
                .isInstanceOf(ProtoSerializationException.class)
                .hasMessageContaining("OrderCreatedEvent");
    }
}
