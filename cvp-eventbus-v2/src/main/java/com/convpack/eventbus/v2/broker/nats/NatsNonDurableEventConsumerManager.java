package com.convpack.eventbus.v2.broker.nats;

import com.convpack.eventbus.v2.api.CvpBrokerType;
import com.convpack.eventbus.v2.api.CvpEventBusHandlerConfigCustomizer;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventBusSubjects;
import com.convpack.eventbus.v2.api.CvpEventHandler;
import com.convpack.eventbus.v2.api.EventConsumerManager;
import com.convpack.eventbus.v2.api.RawEvent;
import com.convpack.eventbus.v2.api.exception.CvpEventSerializationException;
import com.convpack.eventbus.v2.api.exception.CvpInvalidEventHandlerException;
import com.convpack.eventbus.v2.idempotency.CvpEventBusIdempotencyStore;
import com.convpack.eventbus.v2.idempotency.IdempotencyKeyBuilder;
import com.convpack.eventbus.v2.observability.EventMdcContext;
import io.cloudevents.CloudEvent;
import io.nats.client.Connection;
import io.nats.client.Message;
import io.nats.client.Subscription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Non-durable (fire-and-forget, at-most-once) Core NATS {@link EventConsumerManager}.
 *
 * <p>Strictly accepts only {@link CvpEventHandler} beans where
 * {@code handler.handlerType() == CvpBrokerType.NATS && handler.isDurable() == false}.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Subscribing to {@code subject()} (or {@code <subject>.partition.<0..P-1>} when
 *       {@code numberOfPartitions() > 1}).</li>
 *   <li>Spawning {@code numberOfInstances()} Virtual Thread workers per partition, automatically
 *       assigning a shared Core NATS load-balancing queue group when {@code numberOfInstances() > 1}.</li>
 *   <li>Self-healing subscription regeneration if a Core NATS subscription becomes inactive while running.</li>
 *   <li>Micro-batching up to {@code batchSize()} messages within {@code batchWindow}, respecting
 *       {@code consumeDelay()}, and applying two-phase idempotency ({@code "0"} → {@code "1"})
 *       when {@code useIdempotencyStore()} is enabled.</li>
 * </ul>
 */
public final class NatsNonDurableEventConsumerManager implements EventConsumerManager {

    private static final Logger log = LoggerFactory.getLogger(NatsNonDurableEventConsumerManager.class);

    private final Connection connection;
    private final NatsCloudEventCodec codec;
    private final CvpEventBusIdempotencyStore idempotencyStore;
    private final NatsConsumerSettings settings;

    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger inFlightBatches = new AtomicInteger(0);
    private final List<Subscription> activeSubscriptions = new CopyOnWriteArrayList<>();
    private final List<Future<?>> workerFutures = new CopyOnWriteArrayList<>();

    private ExecutorService virtualExecutor;

    public NatsNonDurableEventConsumerManager(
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
        return false;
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
                    .filter(h -> h.handlerType() == CvpBrokerType.NATS && !h.isDurable())
                    .toList();

            if (matching.isEmpty()) {
                log.debug("No non-durable NATS handlers discovered; NatsNonDurableEventConsumerManager idle");
                return;
            }

            virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();
            running.set(true);

            int totalWorkers = 0;
            for (CvpEventHandler handler : matching) {
                totalWorkers += startHandlerWorkers(handler);
            }
            log.info("Started NatsNonDurableEventConsumerManager with {} handler(s) across {} Virtual Thread worker(s)",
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

            for (Subscription sub : activeSubscriptions) {
                safeUnsubscribe(sub);
            }
            activeSubscriptions.clear();

            for (Future<?> future : workerFutures) {
                future.cancel(true);
            }

            awaitInFlightDrain(drainTimeout);
            workerFutures.clear();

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
            log.info("Stopped NatsNonDurableEventConsumerManager cleanly (remaining in-flight batches={})",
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

        Duration effectiveFetchTimeout = customizer != null
                ? customizer.effectiveFetchTimeout(settings.fetchTimeout())
                : settings.fetchTimeout();
        Duration effectiveBatchWindow = customizer != null
                ? customizer.effectiveBatchWindow(settings.batchWindow())
                : settings.batchWindow();
        Duration effectiveRegenBackoff = customizer != null
                ? customizer.effectiveConsumerRegenBackoff(settings.consumerRegenBackoff())
                : settings.consumerRegenBackoff();

        int workersStarted = 0;
        for (int p = 0; p < partitionSubjects.size(); p++) {
            CvpEventBusSubject partSubject = partitionSubjects.get(p);
            String natsSubject = NatsSubjectMapper.toSubscribeSubject(partSubject);
            String scopeName = NatsSubjectMapper.deriveDurableName(handler, baseSubject, p, partitions);
            String queueGroup;
            if (customizer != null && customizer.getQueueGroup() != null && !customizer.getQueueGroup().isBlank()) {
                queueGroup = partitions > 1
                        ? customizer.getQueueGroup().trim() + "-p" + p
                        : customizer.getQueueGroup().trim();
            } else {
                queueGroup = handler.numberOfInstances() > 1
                        ? NatsSubjectMapper.deriveQueueGroup(handler, partSubject)
                        : null;
            }

            CoreBinding binding = new CoreBinding(
                    handler,
                    natsSubject,
                    scopeName,
                    queueGroup,
                    effectiveFetchTimeout,
                    effectiveBatchWindow,
                    effectiveRegenBackoff
            );

            for (int instance = 0; instance < handler.numberOfInstances(); instance++) {
                int workerIndex = instance;
                Subscription initialSub = createSubscription(binding);
                Future<?> future = virtualExecutor.submit(() -> runWorkerLoop(binding, initialSub, workerIndex));
                workerFutures.add(future);
                workersStarted++;
            }

            log.info("Bound non-durable Core NATS handler '{}' on subject '{}' (queueGroup='{}', instances={}, batchSize={}, idempotency={}, cloudEvent={}, customized={})",
                    scopeName, natsSubject, queueGroup != null ? queueGroup : "<none>",
                    handler.numberOfInstances(), handler.batchSize(),
                    handler.useIdempotencyStore(), handler.useCloudEvent(), customizer != null);
        }
        return workersStarted;
    }

    private void runWorkerLoop(CoreBinding binding, Subscription initialSubscription, int workerIndex) {
        Subscription subscription = initialSubscription;
        int batchSize = binding.handler().batchSize();

        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                if (subscription == null || !subscription.isActive()) {
                    log.warn("Core NATS subscription '{}' (worker #{}) became inactive; regenerating after {}",
                            binding.scopeName(), workerIndex, binding.consumerRegenBackoff());
                    if (subscription != null) {
                        activeSubscriptions.remove(subscription);
                    }
                    sleepInterruptibly(binding.consumerRegenBackoff());
                    if (!running.get()) {
                        break;
                    }
                    subscription = createSubscription(binding);
                }

                List<Message> batch = pollMicroBatch(subscription, batchSize, binding.fetchTimeout(), binding.batchWindow());
                if (!batch.isEmpty()) {
                    processBatch(binding, batch);
                    sleepInterruptibly(binding.handler().consumeDelay());
                } else {
                    sleepInterruptibly(binding.handler().consumeDelay());
                }
            } catch (InterruptedException ex) {
                if (!running.get()) {
                    Thread.currentThread().interrupt();
                    break;
                }
            } catch (RuntimeException ex) {
                if (!running.get()) {
                    break;
                }
                log.error("Error in non-durable Core NATS worker '{}' (#{}): {}",
                        binding.scopeName(), workerIndex, ex.getMessage(), ex);
                sleepInterruptibly(binding.consumerRegenBackoff());
            }
        }

        if (subscription != null) {
            activeSubscriptions.remove(subscription);
            safeUnsubscribe(subscription);
        }
    }

    private List<Message> pollMicroBatch(
            Subscription subscription,
            int batchSize,
            Duration fetchTimeout,
            Duration batchWindow
    ) throws InterruptedException {
        Message first = subscription.nextMessage(fetchTimeout);
        if (first == null) {
            return List.of();
        }
        List<Message> batch = new ArrayList<>(batchSize);
        batch.add(first);

        if (batchSize <= 1) {
            return batch;
        }

        long windowDeadlineNanos = System.nanoTime() + batchWindow.toNanos();
        while (running.get() && batch.size() < batchSize) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(windowDeadlineNanos - System.nanoTime());
            if (remainingMs <= 0) {
                break;
            }
            Message next = subscription.nextMessage(Duration.ofMillis(remainingMs));
            if (next == null) {
                break;
            }
            batch.add(next);
        }
        return batch;
    }

    private void processBatch(CoreBinding binding, List<Message> rawMessages) {
        inFlightBatches.incrementAndGet();
        try {
            if (binding.handler().useCloudEvent()) {
                processCloudEventBatch(binding, rawMessages);
            } else {
                processRawEventBatch(binding, rawMessages);
            }
        } finally {
            inFlightBatches.decrementAndGet();
        }
    }

    private void processCloudEventBatch(CoreBinding binding, List<Message> rawMessages) {
        CvpEventHandler handler = binding.handler();
        List<CloudEvent> pendingEvents = new ArrayList<>(rawMessages.size());
        List<String> pendingKeys = new ArrayList<>(rawMessages.size());

        for (Message msg : rawMessages) {
            CloudEvent event;
            try {
                event = codec.decode(msg);
            } catch (CvpEventSerializationException ex) {
                log.error("CloudEvent decode failure on non-durable handler '{}' subject '{}': {}",
                        binding.scopeName(), binding.natsSubject(), ex.getMessage(), ex);
                continue;
            }

            String key = null;
            if (handler.useIdempotencyStore()) {
                key = IdempotencyKeyBuilder.buildKey(binding.scopeName(), event.getId());
                if (idempotencyStore.isAlreadyProcessed(key)) {
                    log.debug("Skipping duplicate CloudEvent id={} on non-durable handler '{}'",
                            event.getId(), binding.scopeName());
                    continue;
                }
                idempotencyStore.markInProgress(key, handler.idempotencyTtl());
            }

            pendingEvents.add(event);
            pendingKeys.add(key);
        }

        if (pendingEvents.isEmpty()) {
            return;
        }

        try (EventMdcContext.Scope ignored = EventMdcContext.openForBatch(
                binding.scopeName(), binding.natsSubject(), pendingEvents.size())) {
            List<CloudEvent> returned = handler.handle(List.copyOf(pendingEvents));
            if (handler.useIdempotencyStore()) {
                Set<String> ackedIds = null;
                if (returned != null) {
                    ackedIds = new HashSet<>(returned.size());
                    for (CloudEvent ev : returned) {
                        if (ev != null && ev.getId() != null) {
                            ackedIds.add(ev.getId());
                        }
                    }
                }
                for (int i = 0; i < pendingEvents.size(); i++) {
                    String key = pendingKeys.get(i);
                    if (key != null && (ackedIds == null || ackedIds.contains(pendingEvents.get(i).getId()))) {
                        idempotencyStore.markProcessed(key, handler.idempotencyTtl());
                    }
                }
            }
        } catch (RuntimeException ex) {
            log.error("Unhandled error in non-durable Core NATS handler '{}' on subject '{}': {}",
                    binding.scopeName(), binding.natsSubject(), ex.getMessage(), ex);
        }
    }

    private void processRawEventBatch(CoreBinding binding, List<Message> rawMessages) {
        CvpEventHandler handler = binding.handler();
        List<RawEvent> pendingEvents = new ArrayList<>(rawMessages.size());
        List<String> pendingKeys = new ArrayList<>(rawMessages.size());

        for (Message msg : rawMessages) {
            RawEvent rawEvent = codec.decodeRaw(msg);
            String key = null;
            if (handler.useIdempotencyStore()) {
                key = IdempotencyKeyBuilder.buildKey(binding.scopeName(), rawEvent.eventId());
                if (idempotencyStore.isAlreadyProcessed(key)) {
                    log.debug("Skipping duplicate RawEvent id={} on non-durable handler '{}'",
                            rawEvent.eventId(), binding.scopeName());
                    continue;
                }
                idempotencyStore.markInProgress(key, handler.idempotencyTtl());
            }
            pendingEvents.add(rawEvent);
            pendingKeys.add(key);
        }

        if (pendingEvents.isEmpty()) {
            return;
        }

        try (EventMdcContext.Scope ignored = EventMdcContext.openForBatch(
                binding.scopeName(), binding.natsSubject(), pendingEvents.size())) {
            List<RawEvent> returned = handler.handleRaw(List.copyOf(pendingEvents));
            if (handler.useIdempotencyStore()) {
                Set<String> ackedIds = null;
                if (returned != null) {
                    ackedIds = new HashSet<>(returned.size());
                    for (RawEvent ev : returned) {
                        if (ev != null) {
                            ackedIds.add(ev.eventId());
                        }
                    }
                }
                for (int i = 0; i < pendingEvents.size(); i++) {
                    String key = pendingKeys.get(i);
                    if (key != null && (ackedIds == null || ackedIds.contains(pendingEvents.get(i).eventId()))) {
                        idempotencyStore.markProcessed(key, handler.idempotencyTtl());
                    }
                }
            }
        } catch (RuntimeException ex) {
            log.error("Unhandled error in non-durable Core NATS raw handler '{}' on subject '{}': {}",
                    binding.scopeName(), binding.natsSubject(), ex.getMessage(), ex);
        }
    }

    private Subscription createSubscription(CoreBinding binding) {
        Subscription sub = binding.queueGroup() != null
                ? connection.subscribe(binding.natsSubject(), binding.queueGroup())
                : connection.subscribe(binding.natsSubject());
        activeSubscriptions.add(sub);
        return sub;
    }

    private static void safeUnsubscribe(Subscription sub) {
        try {
            if (sub.isActive()) {
                sub.unsubscribe();
            }
        } catch (Exception ex) {
            log.debug("Error unsubscribing Core NATS subscription: {}", ex.getMessage());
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

    private static CvpNatsHandlerConfigCustomizer resolveNatsCustomizer(CvpEventHandler handler) {
        CvpEventBusHandlerConfigCustomizer raw = handler.configCustomizer();
        if (raw == null) {
            return null;
        }
        if (!(raw instanceof CvpNatsHandlerConfigCustomizer natsCustomizer)) {
            throw new CvpInvalidEventHandlerException(
                    "Non-durable NATS handler " + handler.getClass().getName()
                            + " must return CvpNatsHandlerConfigCustomizer from configCustomizer(), got "
                            + raw.getClass().getName());
        }
        natsCustomizer.validate();
        return natsCustomizer;
    }

    private record CoreBinding(
            CvpEventHandler handler,
            String natsSubject,
            String scopeName,
            String queueGroup,
            Duration fetchTimeout,
            Duration batchWindow,
            Duration consumerRegenBackoff
    ) {
    }
}
