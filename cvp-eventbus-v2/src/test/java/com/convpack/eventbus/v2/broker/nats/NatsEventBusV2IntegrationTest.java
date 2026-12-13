package com.convpack.eventbus.v2.broker.nats;

import com.convpack.eventbus.v2.api.CloudEventFactory;
import com.convpack.eventbus.v2.api.ContentMode;
import com.convpack.eventbus.v2.api.CvpBrokerType;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventBusSubjectPrefix;
import com.convpack.eventbus.v2.api.CvpEventBusSubjects;
import com.convpack.eventbus.v2.api.CvpEventHandler;
import com.convpack.eventbus.v2.api.RawEvent;
import com.convpack.eventbus.v2.idempotency.CvpEventBusIdempotencyStore;
import com.convpack.eventbus.v2.idempotency.IdempotencyKeyBuilder;
import com.convpack.eventbus.v2.idempotency.InMemoryIdempotencyStore;
import com.convpack.eventbus.v2.idempotency.NatsKvIdempotencyStore;
import com.convpack.eventbus.v2.serializer.CompositeEventSerializer;
import com.convpack.eventbus.v2.serializer.JsonEventSerializer;
import com.convpack.eventbus.v2.serializer.ProtobufEventSerializer;
import com.convpack.proto.event.OrderCreatedEvent;
import io.cloudevents.CloudEvent;
import io.nats.client.Connection;
import io.nats.client.ConsumerContext;
import io.nats.client.FetchConsumeOptions;
import io.nats.client.FetchConsumer;
import io.nats.client.Message;
import io.nats.client.Nats;
import io.nats.client.Options;
import io.nats.client.StreamContext;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.DeliverPolicy;
import io.nats.client.api.StorageType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers(disabledWithoutDocker = true)
class NatsEventBusV2IntegrationTest {

    enum TestPrefix implements CvpEventBusSubjectPrefix {
        IT("cvp.v2.it");

        private final String prefix;

        TestPrefix(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public String prefix() {
            return prefix;
        }
    }

    @Container
    static final GenericContainer<?> NATS_CONTAINER = new GenericContainer<>("nats:2.10-alpine")
            .withCommand("-js")
            .withExposedPorts(4222);

    private Connection connection;
    private CompositeEventSerializer serializer;
    private CloudEventFactory eventFactory;
    private NatsCloudEventCodec codec;
    private NatsEventPublisher publisher;

    @BeforeEach
    void setUp() throws Exception {
        String url = "nats://" + NATS_CONTAINER.getHost() + ":" + NATS_CONTAINER.getMappedPort(4222);
        connection = Nats.connect(new Options.Builder().server(url).build());
        serializer = new CompositeEventSerializer(List.of(new ProtobufEventSerializer(), new JsonEventSerializer()));
        eventFactory = new CloudEventFactory(URI.create("urn:convpack:it-v2"), serializer);
        codec = new NatsCloudEventCodec(serializer);
        publisher = new NatsEventPublisher(connection, codec, eventFactory, ContentMode.BINARY);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (connection != null) {
            connection.close();
        }
    }

    @Test
    void durablePartialBatchReturnAndMaxDeliverThreeToDlq() throws Exception {
        CvpEventBusSubject subject = CvpEventBusSubjects.buildFrom(
                TestPrefix.IT, CvpEventBusSubjects.from("maxdeliver"));
        CvpEventBusSubject dlqSubject = CvpEventBusSubjects.dlqOf(subject);

        AtomicInteger failEventDeliveries = new AtomicInteger(0);
        CountDownLatch okReceived = new CountDownLatch(1);
        CountDownLatch failedThreeTimes = new CountDownLatch(3);

        CvpEventHandler handler = new CvpEventHandler() {
            @Override
            public CvpBrokerType handlerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public CvpEventBusSubject subject() {
                return subject;
            }

            @Override
            public boolean isDurable() {
                return true;
            }

            @Override
            public int batchSize() {
                return 2;
            }

            @Override
            public int maxDeliver() {
                return 3;
            }

            @Override
            public List<CloudEvent> handle(List<CloudEvent> events) {
                List<CloudEvent> acked = new ArrayList<>();
                for (CloudEvent ev : events) {
                    if ("ok-event".equals(ev.getSubject())) {
                        acked.add(ev);
                        okReceived.countDown();
                    } else {
                        failEventDeliveries.incrementAndGet();
                        failedThreeTimes.countDown();
                        // Omitted from returned list -> NAK up to maxDeliver=3, then DLQ + TERM
                    }
                }
                return acked;
            }
        };

        NatsConsumerSettings settings = new NatsConsumerSettings(
                StorageType.Memory, ContentMode.BINARY,
                Duration.ofSeconds(5), Duration.ofMillis(100),
                Duration.ofMillis(300), Duration.ofMillis(50),
                Duration.ofSeconds(2), Duration.ofMillis(200)
        );
        NatsDurableEventConsumerManager manager = new NatsDurableEventConsumerManager(
                connection, codec, new InMemoryIdempotencyStore(), settings);
        manager.start(List.of(handler));

        try {
            publisher.publishDurable(subject, eventFactory.create("test.ok", "ok-event", "good", java.util.Map.of()));
            publisher.publishDurable(subject, eventFactory.create("test.fail", "fail-event", "bad", java.util.Map.of()));

            assertThat(okReceived.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(failedThreeTimes.await(10, TimeUnit.SECONDS)).isTrue();

            // Wait briefly to verify no 4th delivery occurs
            Thread.sleep(500);
            assertThat(failEventDeliveries.get()).isEqualTo(3);

            // Verify message landed in <subject>.dlq
            String streamName = NatsSubjectMapper.deriveStreamName(subject);
            StreamContext streamCtx = connection.getStreamContext(streamName);
            ConsumerContext dlqConsumer = streamCtx.createOrUpdateConsumer(ConsumerConfiguration.builder()
                    .filterSubject(dlqSubject.canonicalName())
                    .deliverPolicy(DeliverPolicy.All)
                    .build());

            Message dlqMsg;
            try (FetchConsumer fetch = dlqConsumer.fetch(FetchConsumeOptions.builder().maxMessages(1).expiresIn(3000).build())) {
                dlqMsg = fetch.nextMessage();
            }
            assertThat(dlqMsg).isNotNull();
            assertThat(dlqMsg.getHeaders().getFirst(NatsDurableEventConsumerManager.HEADER_DLQ_DELIVERY_COUNT))
                    .isEqualTo("3");
            assertThat(dlqMsg.getHeaders().getFirst(NatsDurableEventConsumerManager.HEADER_DLQ_REASON))
                    .contains("max-deliveries-exceeded");
        } finally {
            manager.stop(Duration.ofSeconds(5));
        }
    }

    @Test
    void durablePartitionedConsumersAndRawEventsWithNatsKvTwoPhaseIdempotency() throws Exception {
        CvpEventBusSubject baseSubject = CvpEventBusSubjects.buildFrom(
                TestPrefix.IT, CvpEventBusSubjects.from("partitioned.raw"));
        NatsKvIdempotencyStore kvStore = new NatsKvIdempotencyStore(
                connection, "cvp_v2_it_idem_kv", Duration.ofMinutes(10), StorageType.Memory);

        Set<String> seenIds = ConcurrentHashMap.newKeySet();
        List<String> observedInProgressValues = new CopyOnWriteArrayList<>();
        CountDownLatch allProcessed = new CountDownLatch(6);

        CvpEventHandler rawHandler = new CvpEventHandler() {
            @Override
            public CvpBrokerType handlerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public CvpEventBusSubject subject() {
                return baseSubject;
            }

            @Override
            public boolean isDurable() {
                return true;
            }

            @Override
            public boolean useCloudEvent() {
                return false;
            }

            @Override
            public int numberOfPartitions() {
                return 3;
            }

            @Override
            public int batchSize() {
                return 5;
            }

            @Override
            public boolean useIdempotencyStore() {
                return true;
            }

            @Override
            public List<RawEvent> handleRaw(List<RawEvent> events) {
                for (RawEvent ev : events) {
                    // Check at least one partition key currently holds "0" during processing
                    for (int p = 0; p < 3; p++) {
                        String durable = NatsSubjectMapper.deriveDurableName(this, baseSubject, p, 3);
                        String key = IdempotencyKeyBuilder.buildKey(durable, ev.eventId());
                        kvStore.get(key).ifPresent(observedInProgressValues::add);
                    }
                    seenIds.add(ev.eventId());
                    allProcessed.countDown();
                }
                return null; // ACK all -> promotes KV entry from "0" to "1"
            }
        };

        NatsConsumerSettings settings = new NatsConsumerSettings(
                StorageType.Memory, ContentMode.BINARY,
                Duration.ofSeconds(5), Duration.ofMillis(100),
                Duration.ofMillis(300), Duration.ofMillis(50),
                Duration.ofSeconds(2), Duration.ofMillis(200)
        );
        NatsDurableEventConsumerManager manager = new NatsDurableEventConsumerManager(
                connection, codec, kvStore, settings);
        manager.start(List.of(rawHandler));

        try {
            for (int i = 0; i < 6; i++) {
                RawEvent raw = new RawEvent("raw-id-" + i, ("payload-" + i).getBytes(StandardCharsets.UTF_8));
                publisher.publishRawDurablePartitioned(baseSubject, "key-" + i, 3, raw);
            }

            assertThat(allProcessed.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(seenIds).hasSize(6);
            assertThat(observedInProgressValues).contains(CvpEventBusIdempotencyStore.STATUS_IN_PROGRESS);
        } finally {
            manager.stop(Duration.ofSeconds(5));
        }
    }

    @Test
    void durableConsumerRegeneratesAutomaticallyAfterEliminationAndMaintainsHeartbeat() throws Exception {
        CvpEventBusSubject subject = CvpEventBusSubjects.buildFrom(
                TestPrefix.IT, CvpEventBusSubjects.from("selfheal"));

        CountDownLatch firstReceived = new CountDownLatch(1);
        CountDownLatch secondReceived = new CountDownLatch(1);
        AtomicInteger totalCalls = new AtomicInteger(0);

        CvpEventHandler handler = new CvpEventHandler() {
            @Override
            public CvpBrokerType handlerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public CvpEventBusSubject subject() {
                return subject;
            }

            @Override
            public boolean isDurable() {
                return true;
            }

            @Override
            public List<CloudEvent> handle(List<CloudEvent> events) {
                for (CloudEvent ev : events) {
                    totalCalls.incrementAndGet();
                    OrderCreatedEvent order = serializer.deserializeData(ev, OrderCreatedEvent.class);
                    if ("ord-slow".equals(order.getOrderId())) {
                        // Sleep longer than ackWait (1s) so automatic heartbeat must keep it alive
                        try {
                            Thread.sleep(1500);
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                        }
                        firstReceived.countDown();
                    } else if ("ord-after-delete".equals(order.getOrderId())) {
                        secondReceived.countDown();
                    }
                }
                return null;
            }
        };

        NatsConsumerSettings settings = new NatsConsumerSettings(
                StorageType.Memory, ContentMode.BINARY,
                Duration.ofSeconds(1), Duration.ofMillis(100),
                Duration.ofMillis(250), Duration.ofMillis(50),
                Duration.ofMillis(250), Duration.ofMillis(150)
        );
        NatsDurableEventConsumerManager manager = new NatsDurableEventConsumerManager(
                connection, codec, new InMemoryIdempotencyStore(), settings);
        manager.start(List.of(handler));

        try {
            publisher.publishDurable(subject, "order.created",
                    OrderCreatedEvent.newBuilder().setOrderId("ord-slow").build());
            assertThat(firstReceived.await(10, TimeUnit.SECONDS)).isTrue();

            // Simulate consumer elimination on the NATS server
            String streamName = NatsSubjectMapper.deriveStreamName(subject);
            String durableName = NatsSubjectMapper.deriveDurableName(handler, subject, 0, 1);
            connection.jetStreamManagement().deleteConsumer(streamName, durableName);

            // Publish new event — manager must regenerate consumer and receive it
            publisher.publishDurable(subject, "order.created",
                    OrderCreatedEvent.newBuilder().setOrderId("ord-after-delete").build());
            assertThat(secondReceived.await(12, TimeUnit.SECONDS)).isTrue();
            assertThat(totalCalls.get()).isGreaterThanOrEqualTo(2);
        } finally {
            manager.stop(Duration.ofSeconds(5));
        }
    }

    @Test
    void nonDurableCoreNatsBalancesAcrossMultipleInstances() throws Exception {
        CvpEventBusSubject subject = CvpEventBusSubjects.buildFrom(
                TestPrefix.IT, CvpEventBusSubjects.from("core.fanout"));

        CountDownLatch received = new CountDownLatch(10);
        AtomicInteger totalHandled = new AtomicInteger(0);

        CvpEventHandler coreHandler = new CvpEventHandler() {
            @Override
            public CvpBrokerType handlerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public CvpEventBusSubject subject() {
                return subject;
            }

            @Override
            public boolean isDurable() {
                return false;
            }

            @Override
            public int numberOfInstances() {
                return 3;
            }

            @Override
            public int batchSize() {
                return 4;
            }

            @Override
            public List<CloudEvent> handle(List<CloudEvent> events) {
                for (int i = 0; i < events.size(); i++) {
                    totalHandled.incrementAndGet();
                    received.countDown();
                }
                return null;
            }
        };

        NatsNonDurableEventConsumerManager manager = new NatsNonDurableEventConsumerManager(
                connection, codec, new InMemoryIdempotencyStore(), NatsConsumerSettings.defaults());
        manager.start(List.of(coreHandler));

        try {
            connection.flush(Duration.ofSeconds(2));
            for (int i = 0; i < 10; i++) {
                publisher.publish(subject, "core.ping", "msg-" + i);
            }
            assertThat(received.await(10, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(300);
            // Auto queue group ensures 10 published events are handled exactly 10 times total (not 30)
            assertThat(totalHandled.get()).isEqualTo(10);
        } finally {
            manager.stop(Duration.ofSeconds(5));
        }
    }
}
