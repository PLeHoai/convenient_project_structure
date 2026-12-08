package com.convpack.eventbus.broker.console;

import com.convpack.eventbus.api.AckContext;
import com.convpack.eventbus.api.CloudEventFactory;
import com.convpack.eventbus.api.CvpEventBusSubject;
import com.convpack.eventbus.api.CvpEventHandler;
import com.convpack.eventbus.api.CvpEventHandlerDefinition;
import com.convpack.eventbus.api.CvpHandlerConfigCustomizer;
import com.convpack.eventbus.api.DurableTypedCvpEventHandler;
import com.convpack.eventbus.api.PublishResult;
import com.convpack.eventbus.api.exception.NonRetryableEventException;
import com.convpack.eventbus.dispatch.EventHandlerDispatcher;
import com.convpack.eventbus.observability.EventMdcContext;
import com.convpack.eventbus.serializer.CompositeEventSerializer;
import com.convpack.eventbus.serializer.JsonEventSerializer;
import com.convpack.eventbus.serializer.ProtobufEventSerializer;
import com.convpack.proto.event.OrderCreatedEvent;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class ConsoleEventBusTest {

    @Test
    void shouldDispatchTypedProtobufAndPropagateMdcAndRoutePoisonPillToDlq() {
        CompositeEventSerializer serializer = new CompositeEventSerializer(List.of(
                new ProtobufEventSerializer(),
                new JsonEventSerializer()
        ));
        CloudEventFactory factory = new CloudEventFactory(URI.create("urn:convpack:test"), serializer);
        ConsoleEventBus consoleBus = new ConsoleEventBus(factory, new EventHandlerDispatcher(serializer));

        CvpEventBusSubject mainSubject = CvpEventBusSubject.of("cvp.orders.created");
        CvpEventBusSubject dlqSubject = CvpEventBusSubject.of("cvp.orders.dlq");

        AtomicReference<OrderCreatedEvent> received = new AtomicReference<>();
        AtomicReference<String> observedMdcCeId = new AtomicReference<>();
        AtomicReference<CloudEvent> dlqCaptured = new AtomicReference<>();

        DurableTypedCvpEventHandler<OrderCreatedEvent> mainHandler = new DurableTypedCvpEventHandler<>() {
            @Override
            public Class<OrderCreatedEvent> payloadType() {
                return OrderCreatedEvent.class;
            }

            @Override
            public void handle(CloudEvent event, OrderCreatedEvent payload, AckContext ack) {
                observedMdcCeId.set(MDC.get(EventMdcContext.MDC_CE_ID));
                if ("poison".equals(payload.getOrderId())) {
                    throw new NonRetryableEventException("Invalid order ID");
                }
                received.set(payload);
                ack.ack();
            }

            @Override
            public CvpEventHandlerDefinition.HandlerType getHandlerType() {
                return CvpEventHandlerDefinition.HandlerType.CONSOLE;
            }

            @Override
            public CvpEventBusSubject getSubject() {
                return mainSubject;
            }

            @Override
            public CvpHandlerConfigCustomizer<ConsoleHandlerConfig> getConfigCustomizer() {
                return ConsoleHandlerConfigCustomizer.builder()
                        .subject(mainSubject)
                        .dlqSubject(dlqSubject)
                        .durable(true)
                        .build();
            }
        };

        CvpEventHandler dlqHandler = new CvpEventHandler() {
            @Override
            public void handle(CloudEvent event) {
                dlqCaptured.set(event);
            }

            @Override
            public CvpEventHandlerDefinition.HandlerType getHandlerType() {
                return CvpEventHandlerDefinition.HandlerType.CONSOLE;
            }

            @Override
            public CvpEventBusSubject getSubject() {
                return dlqSubject;
            }

            @Override
            public CvpHandlerConfigCustomizer<ConsoleHandlerConfig> getConfigCustomizer() {
                return ConsoleHandlerConfigCustomizer.builder().subject(dlqSubject).build();
            }
        };

        consoleBus.registerHandlers(List.of(mainHandler, dlqHandler));

        OrderCreatedEvent validOrder = OrderCreatedEvent.newBuilder()
                .setOrderId("ord-1")
                .setCustomerId("cust-1")
                .setTotalAmountCents(500L)
                .setCurrency("USD")
                .build();

        CloudEvent validEvent = factory.create(
                "com.convpack.orders.created.v1", null, validOrder,
                Map.of(CloudEventFactory.EXT_CORRELATION_ID, "corr-console-1"));
        PublishResult result = consoleBus.publishDurable(mainSubject, validEvent);

        assertThat(result.durable()).isTrue();
        assertThat(received.get()).isEqualTo(validOrder);
        assertThat(observedMdcCeId.get()).isEqualTo(validEvent.getId());
        assertThat(MDC.get(EventMdcContext.MDC_CE_ID)).isNull();

        OrderCreatedEvent poisonOrder = OrderCreatedEvent.newBuilder().setOrderId("poison").build();
        consoleBus.publishDurable(mainSubject, "com.convpack.orders.created.v1", poisonOrder);
        assertThat(dlqCaptured.get()).isNotNull();
    }
}
