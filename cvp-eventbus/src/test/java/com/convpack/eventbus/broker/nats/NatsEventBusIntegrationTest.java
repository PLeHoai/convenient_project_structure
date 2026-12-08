package com.convpack.eventbus.broker.nats;

import com.convpack.eventbus.api.AckContext;
import com.convpack.eventbus.api.CloudEventFactory;
import com.convpack.eventbus.api.ContentMode;
import com.convpack.eventbus.api.CvpEventBusSubject;
import com.convpack.eventbus.api.CvpEventHandlerDefinition;
import com.convpack.eventbus.api.CvpHandlerConfigCustomizer;
import com.convpack.eventbus.api.DurableTypedCvpEventHandler;
import com.convpack.eventbus.api.PublishResult;
import com.convpack.eventbus.api.TypedCvpEventHandler;
import com.convpack.eventbus.api.exception.NonRetryableEventException;
import com.convpack.eventbus.api.exception.RetryableEventException;
import com.convpack.eventbus.dispatch.EventHandlerDispatcher;
import com.convpack.eventbus.serializer.CompositeEventSerializer;
import com.convpack.eventbus.serializer.JsonEventSerializer;
import com.convpack.eventbus.serializer.ProtobufEventSerializer;
import com.convpack.proto.event.OrderCreatedEvent;
import io.cloudevents.CloudEvent;
import io.nats.client.Connection;
import io.nats.client.Nats;
import io.nats.client.api.StorageType;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Real NATS Core &amp; JetStream Testcontainers integration tests verifying:
 * <ul>
 *   <li>Core NATS fire-and-forget JSON publish/subscribe</li>
 *   <li>JetStream durable Protobuf ({@code cvp-proto}) happy path</li>
 *   <li>Transient {@link RetryableEventException} redelivery via {@code nakWithDelay}</li>
 *   <li>Permanent {@link NonRetryableEventException} &amp; corrupt Protobuf poison-pill {@code term} + DLQ</li>
 *   <li>Durable consumer reconnect after container stop/restart</li>
 *   <li>Graceful shutdown draining an in-flight handler</li>
 * </ul>
 */
@Testcontainers(disabledWithoutDocker = true)
class NatsEventBusIntegrationTest {

    record AuditEvent(String actor, String action) {
    }

    @Container
    static final GenericContainer<?> NATS_CONTAINER = new GenericContainer<>("nats:2.10-alpine")
            .withExposedPorts(4222)
            .withCommand("-js")
            .waitingFor(Wait.forListeningPort());

    private Connection connection;
    private CompositeEventSerializer serializer;
    private CloudEventFactory factory;
    private NatsCloudEventCodec codec;
    private NatsEventPublisher publisher;
    private NatsEventConsumerContainer consumerContainer;

    @BeforeEach
    void setUp() throws Exception {
        String natsUrl = "nats://" + NATS_CONTAINER.getHost() + ":" + NATS_CONTAINER.getMappedPort(4222);
        connection = Nats.connect(natsUrl);
        serializer = new CompositeEventSerializer(List.of(
                new ProtobufEventSerializer(),
                new JsonEventSerializer()
        ));
        factory = new CloudEventFactory(URI.create("urn:convpack:integration-test"), serializer);
        codec = new NatsCloudEventCodec(serializer);
        publisher = new NatsEventPublisher(connection, codec, factory, ContentMode.BINARY);
        consumerContainer = new NatsEventConsumerContainer(
                connection,
                codec,
                new EventHandlerDispatcher(serializer),
                ContentMode.BINARY,
                StorageType.Memory
        );
    }

    @AfterEach
    void tearDown() throws Exception {
        if (consumerContainer != null && consumerContainer.isRunning()) {
            consumerContainer.stop(Duration.ofSeconds(5));
        }
        if (connection != null) {
            connection.close();
        }
    }

    @Test
    void shouldDeliverCoreFireAndForgetJsonEvent() throws Exception {
        CvpEventBusSubject subject = CvpEventBusSubject.of("cvp.it.audit.logged");
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<AuditEvent> received = new AtomicReference<>();

        TypedCvpEventHandler<AuditEvent> handler = new TypedCvpEventHandler<>() {
            @Override
            public Class<AuditEvent> payloadType() {
                return AuditEvent.class;
            }

            @Override
            public void handle(CloudEvent event, AuditEvent payload) {
                received.set(payload);
                latch.countDown();
            }

            @Override
            public CvpEventHandlerDefinition.HandlerType getHandlerType() {
                return CvpEventHandlerDefinition.HandlerType.NATS;
            }

            @Override
            public CvpEventBusSubject getSubject() {
                return subject;
            }

            @Override
            public CvpHandlerConfigCustomizer<NatsHandlerConfig> getConfigCustomizer() {
                return NatsHandlerConfigCustomizer.builder()
                        .subject(subject)
                        .durable(false)
                        .queueGroup("audit-workers")
                        .build();
            }
        };

        consumerContainer.start(List.of(handler));
        PublishResult result = publisher.publish(subject, "com.convpack.audit.logged.v1", new AuditEvent("alice", "LOGIN"));

        assertThat(result.durable()).isFalse();
        assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(received.get()).isEqualTo(new AuditEvent("alice", "LOGIN"));
    }

    @Test
    void shouldDeliverDurableProtobufRetryTransientAndRoutePoisonPillToDlq() throws Exception {
        CvpEventBusSubject subject = CvpEventBusSubject.of("cvp.it.orders.created");
        CvpEventBusSubject dlqSubject = CvpEventBusSubject.of("cvp.it.orders.dlq");

        AtomicInteger retryAttempts = new AtomicInteger(0);
        CountDownLatch happyPathLatch = new CountDownLatch(1);
        CountDownLatch retrySuccessLatch = new CountDownLatch(1);
        CountDownLatch dlqLatch = new CountDownLatch(2); // 1 business NonRetryable + 1 corrupt Protobuf poison pill

        DurableTypedCvpEventHandler<OrderCreatedEvent> orderHandler = new DurableTypedCvpEventHandler<>() {
            @Override
            public Class<OrderCreatedEvent> payloadType() {
                return OrderCreatedEvent.class;
            }

            @Override
            public void handle(CloudEvent event, OrderCreatedEvent payload, AckContext ack) {
                switch (payload.getOrderId()) {
                    case "ord-ok" -> {
                        ack.ack();
                        happyPathLatch.countDown();
                    }
                    case "ord-flaky" -> {
                        if (retryAttempts.incrementAndGet() == 1) {
                            throw new RetryableEventException("Transient DB timeout", null, Duration.ofMillis(100));
                        }
                        ack.ack();
                        retrySuccessLatch.countDown();
                    }
                    case "ord-bad" -> throw new NonRetryableEventException("Rejected business state");
                    default -> ack.ack();
                }
            }

            @Override
            public CvpEventHandlerDefinition.HandlerType getHandlerType() {
                return CvpEventHandlerDefinition.HandlerType.NATS;
            }

            @Override
            public CvpEventBusSubject getSubject() {
                return subject;
            }

            @Override
            public CvpHandlerConfigCustomizer<NatsHandlerConfig> getConfigCustomizer() {
                return NatsHandlerConfigCustomizer.builder()
                        .subject(subject)
                        .dlqSubject(dlqSubject)
                        .durable(true)
                        .streamName("IT_ORDERS_STREAM")
                        .durableName("it-orders-worker")
                        .maxDeliver(5)
                        .nakDelay(Duration.ofMillis(100))
                        .concurrency(2)
                        .build();
            }
        };

        // Watch DLQ subject with a raw Core dispatcher so both valid-envelope business rejects
        // and corrupt-byte Protobuf poison pills are counted
        io.nats.client.Dispatcher dlqRawWatcher = connection.createDispatcher(msg -> dlqLatch.countDown());
        dlqRawWatcher.subscribe("cvp.it.orders.dlq");

        consumerContainer.start(List.of(orderHandler));

        // 1. Happy path Protobuf durable publish
        PublishResult okResult = publisher.publishDurable(subject, "com.convpack.orders.created.v1",
                OrderCreatedEvent.newBuilder().setOrderId("ord-ok").setCurrency("USD").build());
        assertThat(okResult.durable()).isTrue();
        assertThat(okResult.stream()).isEqualTo("IT_ORDERS_STREAM");
        assertThat(happyPathLatch.await(5, TimeUnit.SECONDS)).isTrue();

        // 2. Transient retry -> nak -> redelivery success
        publisher.publishDurable(subject, "com.convpack.orders.created.v1",
                OrderCreatedEvent.newBuilder().setOrderId("ord-flaky").setCurrency("USD").build());
        assertThat(retrySuccessLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(retryAttempts.get()).isEqualTo(2);

        // 3. Business NonRetryableEventException -> term + DLQ
        publisher.publishDurable(subject, "com.convpack.orders.created.v1",
                OrderCreatedEvent.newBuilder().setOrderId("ord-bad").setCurrency("USD").build());

        // 4. Malformed Protobuf wire bytes -> EventSerializationException -> term + DLQ
        Headers poisonHeaders = new Headers();
        poisonHeaders.put("ce-specversion", "1.0");
        poisonHeaders.put("ce-id", "poison-proto-id");
        poisonHeaders.put("ce-source", "urn:convpack:test");
        poisonHeaders.put("ce-type", "com.convpack.orders.created.v1");
        poisonHeaders.put("Content-Type", ProtobufEventSerializer.DATA_CONTENT_TYPE);
        connection.jetStream().publish(NatsMessage.builder()
                .subject("cvp.it.orders.created")
                .headers(poisonHeaders)
                .data(new byte[]{(byte) 0xFF, (byte) 0xFF, (byte) 0x80})
                .build());

        assertThat(dlqLatch.await(5, TimeUnit.SECONDS)).isTrue();
        dlqRawWatcher.unsubscribe("cvp.it.orders.dlq");
    }

    @Test
    void shouldDrainInFlightMessageGracefullyAndResumeAfterReconnect() throws Exception {
        CvpEventBusSubject subject = CvpEventBusSubject.of("cvp.it.drain.events");
        CountDownLatch startedSlowHandler = new CountDownLatch(1);
        CountDownLatch finishedSlowHandler = new CountDownLatch(1);
        CountDownLatch postRestartLatch = new CountDownLatch(1);
        AtomicInteger processedCount = new AtomicInteger(0);

        DurableTypedCvpEventHandler<AuditEvent> handler = new DurableTypedCvpEventHandler<>() {
            @Override
            public Class<AuditEvent> payloadType() {
                return AuditEvent.class;
            }

            @Override
            public void handle(CloudEvent event, AuditEvent payload, AckContext ack) {
                if ("SLOW".equals(payload.action())) {
                    startedSlowHandler.countDown();
                    try {
                        Thread.sleep(300);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                    ack.ack();
                    processedCount.incrementAndGet();
                    finishedSlowHandler.countDown();
                } else {
                    ack.ack();
                    processedCount.incrementAndGet();
                    postRestartLatch.countDown();
                }
            }

            @Override
            public CvpEventHandlerDefinition.HandlerType getHandlerType() {
                return CvpEventHandlerDefinition.HandlerType.NATS;
            }

            @Override
            public CvpEventBusSubject getSubject() {
                return subject;
            }

            @Override
            public CvpHandlerConfigCustomizer<NatsHandlerConfig> getConfigCustomizer() {
                return NatsHandlerConfigCustomizer.builder()
                        .subject(subject)
                        .durable(true)
                        .streamName("IT_DRAIN_STREAM")
                        .durableName("it-drain-worker")
                        .build();
            }
        };

        consumerContainer.start(List.of(handler));
        publisher.publishDurable(subject, "com.convpack.drain.v1", new AuditEvent("sys", "SLOW"));

        assertThat(startedSlowHandler.await(5, TimeUnit.SECONDS)).isTrue();
        // Trigger graceful stop while slow handler is actively in-flight
        consumerContainer.stop(Duration.ofSeconds(5));
        assertThat(finishedSlowHandler.getCount()).isZero();
        assertThat(consumerContainer.inFlightCount()).isZero();

        // Publish while consumer is offline, then restart and verify durable delivery resumes
        publisher.publishDurable(subject, "com.convpack.drain.v1", new AuditEvent("sys", "AFTER_RESTART"));
        consumerContainer.start(List.of(handler));

        assertThat(postRestartLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(processedCount.get()).isEqualTo(2);
    }
}
