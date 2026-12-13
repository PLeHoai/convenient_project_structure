package com.convpack.eventbus.v2.broker.nats;

import com.convpack.eventbus.v2.api.CvpBrokerType;
import com.convpack.eventbus.v2.api.CvpEventBusHandlerConfigCustomizer;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventBusSubjects;
import com.convpack.eventbus.v2.api.CvpEventHandler;
import com.convpack.eventbus.v2.api.EventConsumerManager;
import com.convpack.eventbus.v2.api.RawEvent;
import com.convpack.eventbus.v2.api.exception.EventBusException;
import com.convpack.eventbus.v2.api.exception.EventSerializationException;
import com.convpack.eventbus.v2.api.exception.InvalidEventHandlerException;
import com.convpack.eventbus.v2.api.exception.NonRetryableEventException;
import com.convpack.eventbus.v2.api.exception.RetryableEventException;
import com.convpack.eventbus.v2.idempotency.CvpEventBusIdempotencyStore;
import com.convpack.eventbus.v2.idempotency.IdempotencyKeyBuilder;
import com.convpack.eventbus.v2.observability.EventMdcContext;
import io.cloudevents.CloudEvent;
import io.nats.client.Connection;
import io.nats.client.ConsumerContext;
import io.nats.client.FetchConsumeOptions;
import io.nats.client.FetchConsumer;
import io.nats.client.JetStream;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamManagement;
import io.nats.client.JetStreamStatusCheckedException;
import io.nats.client.Message;
import io.nats.client.StreamContext;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.DeliverPolicy;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.api.StreamInfo;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Durable (at-least-once) NATS JetStream {@link EventConsumerManager}.
 *
 * <p>Strictly accepts only {@link CvpEventHandler} beans where
 * {@code handler.handlerType() == CvpBrokerType.NATS && handler.isDurable() == true}.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Auto-provisioning JetStream streams (including all partitioned subjects
 *       {@code <subject>.partition.<0..P-1>} and DLQ subject {@code <subject>.dlq})
 *       and durable Pull consumers with {@code AckPolicy.Explicit} and broker-registered
 *       {@code maxDeliver} (default {@code 3}).</li>
 *   <li>Self-healing consumer regeneration: detects externally deleted or eliminated
 *       JetStream consumers/streams and automatically re-provisions and resumes pulling.</li>
 *   <li>Spawning {@code numberOfInstances()} Virtual Thread workers per partition,
 *       fetching up to {@code batchSize()} messages per pull cycle with {@code consumeDelay()}.</li>
 *   <li>Sending automatic periodic {@code inProgress()} heartbeats while batches execute
 *       so long-running business logic never suffers premature {@code ackWait} redelivery.</li>
 *   <li>Enforcing two-phase idempotency ({@code null | "0"} → mark {@code "0"} → process →
 *       mark {@code "1"} before ACK; already-{@code "1"} duplicates skipped and ACKed).</li>
 *   <li>Applying user-finalized batch ack/nak semantics ({@code null} = ACK all, empty list =
 *       NAK all for strict ordering, subset = partial ACK/NAK) and routing messages to
 *       {@code <subject>.dlq} + {@code term()} once {@code deliveredCount >= maxDeliver}.</li>
 * </ul>
 */
public final class NatsDurableEventConsumerManager implements EventConsumerManager {

    private static final Logger log = LoggerFactory.getLogger(NatsDurableEventConsumerManager.class);
    private static final int STREAM_NOT_FOUND_ERR_CODE = 10059;
    private static final int HEALTH_PROBE_EMPTY_CYCLES = 4;

    static final String HEADER_DLQ_REASON = "cvp-dlq-reason";
    static final String HEADER_DLQ_ORIGINAL_SUBJECT = "cvp-dlq-original-subject";
    static final String HEADER_DLQ_DELIVERY_COUNT = "cvp-dlq-delivery-count";

    private final Connection connection;
    private final NatsCloudEventCodec codec;
    private final CvpEventBusIdempotencyStore idempotencyStore;
    private final NatsConsumerSettings settings;

    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private final ReentrantLock provisionLock = new ReentrantLock();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger inFlightBatches = new AtomicInteger(0);
    private final List<Future<?>> workerFutures = new CopyOnWriteArrayList<>();

    private ExecutorService virtualExecutor;
    private ScheduledExecutorService heartbeatExecutor;

    public NatsDurableEventConsumerManager(
            Connection connection,
            NatsCloudEventCodec codec,
            CvpEventBusIdempotencyStore idempotencyStore,
            NatsConsumerSettings settings
    ) {
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.codec = Objects.requireNonNull(codec, "codec must not be null");
        this.idempotencyStore = Objects.requireNonNull(idempotencyStore, "idempotencyStore must not be null");
        this.settings = Objects.requireNonNull(settings, "settings must not be null");
    }

    @Override
    public CvpBrokerType brokerType() {
        return CvpBrokerType.NATS;
    }

    @Override
    public boolean supportsDurable() {
        return true;
    }

    @Override
    public void start(List<CvpEventHandler> handlers) {
        Objects.requireNonNull(handlers, "handlers must not be null");
        lifecycleLock.lock();
        try {
            if (running.get()) {
                return;
            }
            List<CvpEventHandler> matching = handlers.stream()
                    .filter(h -> h.handlerType() == CvpBrokerType.NATS && h.isDurable())
                    .toList();

            if (matching.isEmpty()) {
                log.debug("No durable NATS handlers discovered; NatsDurableEventConsumerManager idle");
                return;
            }

            virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();
            heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "cvp-nats-durable-heartbeat");
                t.setDaemon(true);
                return t;
            });
            running.set(true);

            int totalWorkers = 0;
            for (CvpEventHandler handler : matching) {
                totalWorkers += startHandlerWorkers(handler);
            }
            log.info("Started NatsDurableEventConsumerManager with {} handler(s) across {} Virtual Thread worker(s)",
                    matching.size(), totalWorkers);
        } catch (RuntimeException ex) {
            stop(Duration.ofSeconds(5));
            throw ex;
        } finally {
            lifecycleLock.unlock();
        }
    }

    @Override
    public void stop(Duration drainTimeout) {
        Objects.requireNonNull(drainTimeout, "drainTimeout must not be null");
        lifecycleLock.lock();
        try {
            if (!running.compareAndSet(true, false)) {
                return;
            }

            for (Future<?> future : workerFutures) {
                future.cancel(true);
            }

            awaitInFlightDrain(drainTimeout);
            workerFutures.clear();

            if (heartbeatExecutor != null) {
                heartbeatExecutor.shutdownNow();
                heartbeatExecutor = null;
            }

            if (virtualExecutor != null) {
                virtualExecutor.shutdown();
                try {
                    if (!virtualExecutor.awaitTermination(drainTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
                        virtualExecutor.shutdownNow();
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    virtualExecutor.shutdownNow();
                }
                virtualExecutor = null;
            }
            log.info("Stopped NatsDurableEventConsumerManager cleanly (remaining in-flight batches={})",
                    inFlightBatches.get());
        } finally {
            lifecycleLock.unlock();
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    public int inFlightBatchCount() {
        return inFlightBatches.get();
    }

    private int startHandlerWorkers(CvpEventHandler handler) {
        CvpNatsHandlerConfigCustomizer customizer = resolveNatsCustomizer(handler);
        CvpEventBusSubject baseSubject = handler.subject();
        int partitions = handler.numberOfPartitions();
        List<CvpEventBusSubject> partitionSubjects =
                CvpEventBusSubjects.resolvePartitionedSubjects(baseSubject, partitions);
        CvpEventBusSubject dlqSubject = (customizer != null && customizer.getDlqSubject() != null)
                ? customizer.getDlqSubject()
                : CvpEventBusSubjects.dlqOf(baseSubject);

        String dlqNatsSubject = NatsSubjectMapper.toPublishSubject(dlqSubject);
        Set<String> allStreamSubjects = new LinkedHashSet<>();
        for (CvpEventBusSubject partSub : partitionSubjects) {
            allStreamSubjects.add(NatsSubjectMapper.toSubscribeSubject(partSub));
        }
        allStreamSubjects.add(dlqNatsSubject);

        String streamName = resolveTargetStreamName(baseSubject, partitionSubjects, customizer);
        ensureStreamProvisioned(streamName, allStreamSubjects);

        int effectiveMaxDeliver = customizer != null
                ? customizer.effectiveMaxDeliver(handler.maxDeliver())
                : handler.maxDeliver();
        Duration effectiveAckWait = customizer != null
                ? customizer.effectiveAckWait(settings.ackWait())
                : settings.ackWait();
        Duration effectiveNakDelay = customizer != null
                ? customizer.effectiveNakDelay(settings.nakDelay())
                : settings.nakDelay();
        Duration effectiveFetchTimeout = customizer != null
                ? customizer.effectiveFetchTimeout(settings.fetchTimeout())
                : settings.fetchTimeout();
        Duration effectiveHeartbeat = customizer != null
                ? customizer.effectiveHeartbeatInterval(settings.heartbeatInterval(), effectiveAckWait)
                : settings.effectiveHeartbeatInterval();
        Duration effectiveRegenBackoff = customizer != null
                ? customizer.effectiveConsumerRegenBackoff(settings.consumerRegenBackoff())
                : settings.consumerRegenBackoff();

        int workersStarted = 0;
        for (int p = 0; p < partitionSubjects.size(); p++) {
            CvpEventBusSubject partSubject = partitionSubjects.get(p);
            String natsSubject = NatsSubjectMapper.toSubscribeSubject(partSubject);
            String defaultDurableName = NatsSubjectMapper.deriveDurableName(handler, baseSubject, p, partitions);
            String durableName = customizer != null
                    ? customizer.resolveDurableName(defaultDurableName, p, partitions)
                    : defaultDurableName;

            PartitionBinding binding = new PartitionBinding(
                    handler,
                    customizer,
                    streamName,
                    allStreamSubjects,
                    natsSubject,
                    dlqNatsSubject,
                    durableName,
                    effectiveMaxDeliver,
                    effectiveAckWait,
                    effectiveNakDelay,
                    effectiveFetchTimeout,
                    effectiveHeartbeat,
                    effectiveRegenBackoff
            );

            // Eagerly provision consumer once before launching workers so startup fails fast on broker misconfiguration
            ensureConsumerContext(binding);

            for (int instance = 0; instance < handler.numberOfInstances(); instance++) {
                int workerIndex = instance;
                Future<?> future = virtualExecutor.submit(() -> runWorkerLoop(binding, workerIndex));
                workerFutures.add(future);
                workersStarted++;
            }

            log.info("Bound durable NATS consumer '{}' on stream '{}' subject '{}' (instances={}, batchSize={}, maxDeliver={}, ackWait={}, idempotency={}, cloudEvent={}, customized={})",
                    durableName, streamName, natsSubject, handler.numberOfInstances(),
                    handler.batchSize(), effectiveMaxDeliver, effectiveAckWait,
                    handler.useIdempotencyStore(), handler.useCloudEvent(), customizer != null);
        }
        return workersStarted;
    }

    private void runWorkerLoop(PartitionBinding binding, int workerIndex) {
        ConsumerContext consumerContext = null;
        int consecutiveEmptyFetches = 0;

        FetchConsumeOptions fetchOptions = FetchConsumeOptions.builder()
                .maxMessages(binding.handler().batchSize())
                .expiresIn(binding.fetchTimeout().toMillis())
                .build();

        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                if (consumerContext == null) {
                    consumerContext = ensureConsumerContext(binding);
                    consecutiveEmptyFetches = 0;
                }

                List<Message> fetched = fetchBatch(consumerContext, fetchOptions);
                if (!fetched.isEmpty()) {
                    consecutiveEmptyFetches = 0;
                    processBatch(binding, fetched);
                    sleepInterruptibly(binding.handler().consumeDelay());
                } else {
                    consecutiveEmptyFetches++;
                    if (consecutiveEmptyFetches >= HEALTH_PROBE_EMPTY_CYCLES) {
                        consecutiveEmptyFetches = 0;
                        // Periodically verify the durable consumer still exists on the broker (self-healing if deleted while idle)
                        consumerContext.getConsumerInfo();
                    }
                    sleepInterruptibly(binding.handler().consumeDelay());
                }
            } catch (InterruptedException ex) {
                if (!running.get()) {
                    Thread.currentThread().interrupt();
                    break;
                }
            } catch (JetStreamApiException | JetStreamStatusCheckedException | IOException ex) {
                if (!running.get()) {
                    break;
                }
                log.warn("Durable NATS consumer '{}' (worker #{}) encountered broker/consumer disruption ({}); regenerating consumer after {}",
                        binding.durableName(), workerIndex, ex.getMessage(), binding.consumerRegenBackoff());
                consumerContext = null;
                sleepInterruptibly(binding.consumerRegenBackoff());
            } catch (RuntimeException ex) {
                if (!running.get()) {
                    break;
                }
                log.error("Unexpected error in durable NATS worker '{}' (#{}); continuing after {}",
                        binding.durableName(), workerIndex, binding.consumerRegenBackoff(), ex);
                consumerContext = null;
                sleepInterruptibly(binding.consumerRegenBackoff());
            }
        }
    }

    private List<Message> fetchBatch(ConsumerContext consumerContext, FetchConsumeOptions options)
            throws IOException, JetStreamApiException, InterruptedException, JetStreamStatusCheckedException {
        List<Message> batch = new ArrayList<>();
        try (FetchConsumer fetchConsumer = consumerContext.fetch(options)) {
            Message msg;
            while (running.get() && (msg = fetchConsumer.nextMessage()) != null) {
                batch.add(msg);
            }
        } catch (IOException | JetStreamApiException | InterruptedException | JetStreamStatusCheckedException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IOException("Error closing JetStream FetchConsumer", ex);
        }
        return batch;
    }

    private void processBatch(PartitionBinding binding, List<Message> rawMessages) {
        inFlightBatches.incrementAndGet();
        ScheduledFuture<?> heartbeatTask = startHeartbeat(rawMessages, binding.durableName(), binding.heartbeatInterval());
        try {
            if (binding.handler().useCloudEvent()) {
                processCloudEventBatch(binding, rawMessages);
            } else {
                processRawEventBatch(binding, rawMessages);
            }
        } finally {
            if (heartbeatTask != null) {
                heartbeatTask.cancel(false);
            }
            inFlightBatches.decrementAndGet();
        }
    }

    private void processCloudEventBatch(PartitionBinding binding, List<Message> rawMessages) {
        CvpEventHandler handler = binding.handler();
        List<TrackedCloudItem> pending = new ArrayList<>(rawMessages.size());

        for (Message msg : rawMessages) {
            CloudEvent event;
            try {
                event = codec.decode(msg);
            } catch (EventSerializationException ex) {
                log.error("Poison pill CloudEvent decode failure on durable consumer '{}' subject '{}': {}",
                        binding.durableName(), binding.natsSubject(), ex.getMessage(), ex);
                routeRawToDlq(binding, msg, "decode-failure: " + ex.getMessage(), deliveryCountOf(msg));
                safeTerm(msg);
                continue;
            }

            String idempotencyKey = null;
            if (handler.useIdempotencyStore()) {
                idempotencyKey = IdempotencyKeyBuilder.buildKey(binding.durableName(), event.getId());
                if (idempotencyStore.isAlreadyProcessed(idempotencyKey)) {
                    log.debug("Skipping already-processed CloudEvent id={} on consumer '{}' (idempotency=1)",
                            event.getId(), binding.durableName());
                    safeAck(msg);
                    continue;
                }
                // Phase 1: Mark as "0" (in-progress) before executing handler
                idempotencyStore.markInProgress(idempotencyKey, handler.idempotencyTtl());
            }

            pending.add(new TrackedCloudItem(event, msg, idempotencyKey, deliveryCountOf(msg)));
        }

        if (pending.isEmpty()) {
            return;
        }

        List<CloudEvent> eventsToProcess = pending.stream().map(TrackedCloudItem::event).toList();
        try (EventMdcContext.Scope ignored = EventMdcContext.openForBatch(
                binding.durableName(), binding.natsSubject(), eventsToProcess.size())) {

            List<CloudEvent> returned = handler.handle(eventsToProcess);
            Set<String> ackedIds = null;
            if (returned != null) {
                ackedIds = new HashSet<>(returned.size());
                for (CloudEvent ev : returned) {
                    if (ev != null && ev.getId() != null) {
                        ackedIds.add(ev.getId());
                    }
                }
            }

            BatchAckDecision<TrackedCloudItem> decision =
                    BatchAckDecision.evaluate(pending, ackedIds, binding.maxDeliver());
            finalizeCloudDecision(binding, decision, binding.nakDelay());
        } catch (NonRetryableEventException ex) {
            log.error("Non-retryable error in durable handler '{}' on subject '{}': {}",
                    binding.durableName(), binding.natsSubject(), ex.getMessage(), ex);
            for (TrackedCloudItem item : pending) {
                routeCloudEventToDlq(binding, item.event(), ex.getMessage(), item.deliveredCount());
                safeTerm(item.message());
            }
        } catch (RetryableEventException ex) {
            Duration delay = ex.retryDelay().orElse(binding.nakDelay());
            log.warn("Retryable error in durable handler '{}' on subject '{}' (delay={}): {}",
                    binding.durableName(), binding.natsSubject(), delay, ex.getMessage());
            BatchAckDecision<TrackedCloudItem> allFailed =
                    BatchAckDecision.evaluate(pending, Set.of(), binding.maxDeliver());
            finalizeCloudDecision(binding, allFailed, delay);
        } catch (RuntimeException ex) {
            log.error("Unhandled runtime error in durable handler '{}' on subject '{}': {}",
                    binding.durableName(), binding.natsSubject(), ex.getMessage(), ex);
            BatchAckDecision<TrackedCloudItem> allFailed =
                    BatchAckDecision.evaluate(pending, Set.of(), binding.maxDeliver());
            finalizeCloudDecision(binding, allFailed, binding.nakDelay());
        }
    }

    private void processRawEventBatch(PartitionBinding binding, List<Message> rawMessages) {
        CvpEventHandler handler = binding.handler();
        List<TrackedRawItem> pending = new ArrayList<>(rawMessages.size());

        for (Message msg : rawMessages) {
            RawEvent rawEvent = codec.decodeRaw(msg);
            String idempotencyKey = null;
            if (handler.useIdempotencyStore()) {
                idempotencyKey = IdempotencyKeyBuilder.buildKey(binding.durableName(), rawEvent.eventId());
                if (idempotencyStore.isAlreadyProcessed(idempotencyKey)) {
                    log.debug("Skipping already-processed RawEvent id={} on consumer '{}' (idempotency=1)",
                            rawEvent.eventId(), binding.durableName());
                    safeAck(msg);
                    continue;
                }
                // Phase 1: Mark as "0" (in-progress) before executing handler
                idempotencyStore.markInProgress(idempotencyKey, handler.idempotencyTtl());
            }

            pending.add(new TrackedRawItem(rawEvent, msg, idempotencyKey, deliveryCountOf(msg)));
        }

        if (pending.isEmpty()) {
            return;
        }

        List<RawEvent> rawToProcess = pending.stream().map(TrackedRawItem::rawEvent).toList();
        try (EventMdcContext.Scope ignored = EventMdcContext.openForBatch(
                binding.durableName(), binding.natsSubject(), rawToProcess.size())) {

            List<RawEvent> returned = handler.handleRaw(rawToProcess);
            Set<String> ackedIds = null;
            if (returned != null) {
                ackedIds = new HashSet<>(returned.size());
                for (RawEvent ev : returned) {
                    if (ev != null) {
                        ackedIds.add(ev.eventId());
                    }
                }
            }

            BatchAckDecision<TrackedRawItem> decision =
                    BatchAckDecision.evaluate(pending, ackedIds, binding.maxDeliver());
            finalizeRawDecision(binding, decision, binding.nakDelay());
        } catch (NonRetryableEventException ex) {
            log.error("Non-retryable error in durable raw handler '{}' on subject '{}': {}",
                    binding.durableName(), binding.natsSubject(), ex.getMessage(), ex);
            for (TrackedRawItem item : pending) {
                routeRawToDlq(binding, item.message(), ex.getMessage(), item.deliveredCount());
                safeTerm(item.message());
            }
        } catch (RetryableEventException ex) {
            Duration delay = ex.retryDelay().orElse(binding.nakDelay());
            log.warn("Retryable error in durable raw handler '{}' on subject '{}' (delay={}): {}",
                    binding.durableName(), binding.natsSubject(), delay, ex.getMessage());
            BatchAckDecision<TrackedRawItem> allFailed =
                    BatchAckDecision.evaluate(pending, Set.of(), binding.maxDeliver());
            finalizeRawDecision(binding, allFailed, delay);
        } catch (RuntimeException ex) {
            log.error("Unhandled runtime error in durable raw handler '{}' on subject '{}': {}",
                    binding.durableName(), binding.natsSubject(), ex.getMessage(), ex);
            BatchAckDecision<TrackedRawItem> allFailed =
                    BatchAckDecision.evaluate(pending, Set.of(), binding.maxDeliver());
            finalizeRawDecision(binding, allFailed, binding.nakDelay());
        }
    }

    private void finalizeCloudDecision(
            PartitionBinding binding,
            BatchAckDecision<TrackedCloudItem> decision,
            Duration nakDelay
    ) {
        CvpEventHandler handler = binding.handler();
        for (TrackedCloudItem item : decision.toAck()) {
            if (item.idempotencyKey() != null) {
                // Phase 2: Mark as "1" (processed) BEFORE broker ACK
                idempotencyStore.markProcessed(item.idempotencyKey(), handler.idempotencyTtl());
            }
            safeAck(item.message());
        }
        for (TrackedCloudItem item : decision.toNak()) {
            safeNak(item.message(), nakDelay);
        }
        for (TrackedCloudItem item : decision.toDlq()) {
            String reason = "max-deliveries-exceeded (" + item.deliveredCount() + "/" + binding.maxDeliver() + ")";
            log.warn("CloudEvent id={} on consumer '{}' reached maxDeliver={}; routing to DLQ '{}'",
                    item.eventId(), binding.durableName(), binding.maxDeliver(), binding.dlqNatsSubject());
            routeCloudEventToDlq(binding, item.event(), reason, item.deliveredCount());
            safeTerm(item.message());
        }
    }

    private void finalizeRawDecision(
            PartitionBinding binding,
            BatchAckDecision<TrackedRawItem> decision,
            Duration nakDelay
    ) {
        CvpEventHandler handler = binding.handler();
        for (TrackedRawItem item : decision.toAck()) {
            if (item.idempotencyKey() != null) {
                // Phase 2: Mark as "1" (processed) BEFORE broker ACK
                idempotencyStore.markProcessed(item.idempotencyKey(), handler.idempotencyTtl());
            }
            safeAck(item.message());
        }
        for (TrackedRawItem item : decision.toNak()) {
            safeNak(item.message(), nakDelay);
        }
        for (TrackedRawItem item : decision.toDlq()) {
            String reason = "max-deliveries-exceeded (" + item.deliveredCount() + "/" + binding.maxDeliver() + ")";
            log.warn("RawEvent id={} on consumer '{}' reached maxDeliver={}; routing to DLQ '{}'",
                    item.eventId(), binding.durableName(), binding.maxDeliver(), binding.dlqNatsSubject());
            routeRawToDlq(binding, item.message(), reason, item.deliveredCount());
            safeTerm(item.message());
        }
    }

    private ScheduledFuture<?> startHeartbeat(List<Message> messages, String durableName, Duration heartbeatInterval) {
        ScheduledExecutorService scheduler = this.heartbeatExecutor;
        if (scheduler == null || messages.isEmpty()) {
            return null;
        }
        long intervalMs = Math.max(50L, heartbeatInterval.toMillis());
        return scheduler.scheduleAtFixedRate(() -> {
            for (Message msg : messages) {
                try {
                    msg.inProgress();
                } catch (Exception ex) {
                    log.debug("Heartbeat inProgress() ignored for consumer '{}': {}", durableName, ex.getMessage());
                }
            }
        }, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    private ConsumerContext ensureConsumerContext(PartitionBinding binding) {
        provisionLock.lock();
        try {
            ensureStreamProvisioned(binding.streamName(), binding.allStreamSubjects());

            CvpEventHandler handler = binding.handler();
            long defaultMaxAckPending = Math.max(1000L, (long) handler.batchSize() * handler.numberOfInstances() * 4L);

            ConsumerConfiguration consumerConfig;
            if (binding.customizer() != null) {
                consumerConfig = binding.customizer().toConsumerConfiguration(
                        binding.durableName(),
                        binding.natsSubject(),
                        handler.maxDeliver(),
                        settings.ackWait(),
                        defaultMaxAckPending
                );
            } else {
                consumerConfig = ConsumerConfiguration.builder()
                        .durable(binding.durableName())
                        .filterSubject(binding.natsSubject())
                        .ackPolicy(AckPolicy.Explicit)
                        .deliverPolicy(DeliverPolicy.All)
                        .ackWait(binding.ackWait())
                        .maxDeliver(binding.maxDeliver())
                        .maxAckPending(defaultMaxAckPending)
                        .build();
            }

            StreamContext streamContext = connection.getStreamContext(binding.streamName());
            return streamContext.createOrUpdateConsumer(consumerConfig);
        } catch (IOException | JetStreamApiException ex) {
            throw new EventBusException(
                    "Failed to provision/regenerate durable JetStream consumer '" + binding.durableName()
                            + "' on stream '" + binding.streamName() + "'", ex);
        } finally {
            provisionLock.unlock();
        }
    }

    private String resolveTargetStreamName(
            CvpEventBusSubject baseSubject,
            List<CvpEventBusSubject> partitionSubjects,
            CvpNatsHandlerConfigCustomizer customizer
    ) {
        if (customizer != null && customizer.getStreamName() != null && !customizer.getStreamName().isBlank()) {
            return customizer.getStreamName().trim();
        }
        // Check whether an existing JetStream stream (e.g. provisioned by CvpNatsStreamInitializerManager)
        // already owns this handler's subject so we attach cleanly without overlapping stream creation.
        String sampleSubject = NatsSubjectMapper.toSubscribeSubject(partitionSubjects.get(0));
        provisionLock.lock();
        try {
            JetStreamManagement jsm = connection.jetStreamManagement();
            for (StreamInfo info : jsm.getStreams()) {
                if (NatsSubjectMapper.isCoveredBy(sampleSubject, info.getConfiguration().getSubjects())) {
                    return info.getConfiguration().getName();
                }
            }
        } catch (IOException | JetStreamApiException ex) {
            log.debug("Could not scan existing streams for subject '{}'; falling back to derived stream name: {}",
                    sampleSubject, ex.getMessage());
        } finally {
            provisionLock.unlock();
        }
        return NatsSubjectMapper.deriveStreamName(baseSubject);
    }

    private void ensureStreamProvisioned(String streamName, Set<String> requiredSubjects) {
        provisionLock.lock();
        try {
            JetStreamManagement jsm = connection.jetStreamManagement();
            try {
                StreamInfo existing = jsm.getStreamInfo(streamName);
                List<String> existingSubjects = existing.getConfiguration().getSubjects();
                Set<String> merged = new LinkedHashSet<>(existingSubjects);
                boolean changed = false;
                for (String required : requiredSubjects) {
                    if (!NatsSubjectMapper.isCoveredBy(required, existingSubjects)) {
                        if (merged.add(required)) {
                            changed = true;
                        }
                    }
                }
                if (changed) {
                    StreamConfiguration updated = StreamConfiguration.builder(existing.getConfiguration())
                            .subjects(merged)
                            .build();
                    jsm.updateStream(updated);
                    log.info("Auto-merged missing partition/DLQ subjects onto JetStream stream '{}': {}",
                            streamName, merged);
                }
            } catch (JetStreamApiException ex) {
                if (ex.getApiErrorCode() != STREAM_NOT_FOUND_ERR_CODE) {
                    throw ex;
                }
                StreamConfiguration created = StreamConfiguration.builder()
                        .name(streamName)
                        .subjects(requiredSubjects)
                        .storageType(settings.defaultStreamStorageType())
                        .build();
                jsm.addStream(created);
                log.info("Auto-provisioned JetStream stream '{}' with subjects {}", streamName, requiredSubjects);
            }
        } catch (IOException | JetStreamApiException ex) {
            throw new EventBusException("Failed to provision JetStream stream '" + streamName + "'", ex);
        } finally {
            provisionLock.unlock();
        }
    }

    private static CvpNatsHandlerConfigCustomizer resolveNatsCustomizer(CvpEventHandler handler) {
        CvpEventBusHandlerConfigCustomizer raw = handler.configCustomizer();
        if (raw == null) {
            return null;
        }
        if (!(raw instanceof CvpNatsHandlerConfigCustomizer natsCustomizer)) {
            throw new InvalidEventHandlerException(
                    "Durable NATS handler " + handler.getClass().getName()
                            + " must return CvpNatsHandlerConfigCustomizer from configCustomizer(), got "
                            + raw.getClass().getName());
        }
        natsCustomizer.validateForDurablePull();
        return natsCustomizer;
    }

    private void routeCloudEventToDlq(PartitionBinding binding, CloudEvent event, String reason, long deliveredCount) {
        try {
            NatsMessage encoded = codec.encode(binding.dlqNatsSubject(), event, settings.dlqContentMode());
            Headers headers = encoded.getHeaders() != null ? encoded.getHeaders() : new Headers();
            headers.put(HEADER_DLQ_ORIGINAL_SUBJECT, binding.natsSubject());
            headers.put(HEADER_DLQ_DELIVERY_COUNT, Long.toString(deliveredCount));
            if (reason != null) {
                headers.put(HEADER_DLQ_REASON, reason);
            }
            // Clear Nats-Msg-Id so DLQ publish is never deduplicated against the original stream entry
            headers.remove(NatsCloudEventCodec.HEADER_NATS_MSG_ID);

            NatsMessage dlqMsg = NatsMessage.builder()
                    .subject(binding.dlqNatsSubject())
                    .headers(headers)
                    .data(encoded.getData())
                    .build();

            JetStream js = connection.jetStream();
            js.publish(dlqMsg);
        } catch (Exception dlqEx) {
            log.error("Failed to publish CloudEvent id={} to NATS DLQ '{}'",
                    event.getId(), binding.dlqNatsSubject(), dlqEx);
        }
    }

    private void routeRawToDlq(PartitionBinding binding, Message original, String reason, long deliveredCount) {
        try {
            Headers headers = new Headers();
            if (original.getHeaders() != null) {
                for (String key : original.getHeaders().keySet()) {
                    if (!NatsCloudEventCodec.HEADER_NATS_MSG_ID.equalsIgnoreCase(key)) {
                        headers.put(key, original.getHeaders().get(key));
                    }
                }
            }
            headers.put(HEADER_DLQ_ORIGINAL_SUBJECT, original.getSubject());
            headers.put(HEADER_DLQ_DELIVERY_COUNT, Long.toString(deliveredCount));
            if (reason != null) {
                headers.put(HEADER_DLQ_REASON, reason);
            }
            NatsMessage dlqMsg = NatsMessage.builder()
                    .subject(binding.dlqNatsSubject())
                    .headers(headers)
                    .data(original.getData())
                    .build();

            JetStream js = connection.jetStream();
            js.publish(dlqMsg);
        } catch (Exception dlqEx) {
            log.error("Failed to route raw message from '{}' to NATS DLQ '{}'",
                    original.getSubject(), binding.dlqNatsSubject(), dlqEx);
        }
    }

    private static long deliveryCountOf(Message msg) {
        if (msg.isJetStream() && msg.metaData() != null) {
            return Math.max(1L, msg.metaData().deliveredCount());
        }
        return 1L;
    }

    private static void safeAck(Message msg) {
        try {
            msg.ack();
        } catch (Exception ex) {
            log.warn("Failed to ACK JetStream message on '{}': {}", msg.getSubject(), ex.getMessage());
        }
    }

    private static void safeNak(Message msg, Duration delay) {
        try {
            if (delay == null || delay.isZero() || delay.isNegative()) {
                msg.nak();
            } else {
                msg.nakWithDelay(delay);
            }
        } catch (Exception ex) {
            log.warn("Failed to NAK JetStream message on '{}': {}", msg.getSubject(), ex.getMessage());
        }
    }

    private static void safeTerm(Message msg) {
        try {
            msg.term();
        } catch (Exception ex) {
            log.warn("Failed to TERM JetStream message on '{}': {}", msg.getSubject(), ex.getMessage());
        }
    }

    private void sleepInterruptibly(Duration duration) {
        if (duration == null || duration.isZero() || duration.isNegative() || !running.get()) {
            return;
        }
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException ex) {
            if (!running.get()) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void awaitInFlightDrain(Duration timeout) {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        while (inFlightBatches.get() > 0 && System.nanoTime() < deadlineNanos) {
            try {
                Thread.sleep(25);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private record PartitionBinding(
            CvpEventHandler handler,
            CvpNatsHandlerConfigCustomizer customizer,
            String streamName,
            Set<String> allStreamSubjects,
            String natsSubject,
            String dlqNatsSubject,
            String durableName,
            int maxDeliver,
            Duration ackWait,
            Duration nakDelay,
            Duration fetchTimeout,
            Duration heartbeatInterval,
            Duration consumerRegenBackoff
    ) {
    }

    private record TrackedCloudItem(
            CloudEvent event,
            Message message,
            String idempotencyKey,
            long deliveredCount
    ) implements BatchAckDecision.DeliveryItem {
        @Override
        public String eventId() {
            return event.getId();
        }
    }

    private record TrackedRawItem(
            RawEvent rawEvent,
            Message message,
            String idempotencyKey,
            long deliveredCount
    ) implements BatchAckDecision.DeliveryItem {
        @Override
        public String eventId() {
            return rawEvent.eventId();
        }
    }
}
