package com.convpack.eventbus.broker.nats;

import com.convpack.eventbus.api.ContentMode;
import com.convpack.eventbus.api.CvpEventBusHandler;
import com.convpack.eventbus.api.CvpEventHandlerDefinition;
import com.convpack.eventbus.api.HandlerConfig;
import com.convpack.eventbus.api.exception.EventBusException;
import com.convpack.eventbus.api.exception.NonRetryableEventException;
import com.convpack.eventbus.api.exception.RetryableEventException;
import com.convpack.eventbus.dispatch.EventHandlerDispatcher;
import io.cloudevents.CloudEvent;
import io.nats.client.Connection;
import io.nats.client.ConsumeOptions;
import io.nats.client.ConsumerContext;
import io.nats.client.Dispatcher;
import io.nats.client.JetStream;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamManagement;
import io.nats.client.Message;
import io.nats.client.MessageConsumer;
import io.nats.client.StreamContext;
import io.nats.client.api.StorageType;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.api.StreamInfo;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Manages NATS Core (fire-and-forget) dispatchers and NATS JetStream durable Pull consumers
 * for registered {@link CvpEventBusHandler} beans.
 *
 * <p>Concurrency &amp; Virtual Thread safety:
 * <ul>
 *   <li>Uses {@link ReentrantLock} (never {@code synchronized} around I/O) to protect lifecycle transitions.</li>
 *   <li>Executes handler invocations on Java 21 Virtual Threads bounded by per-handler concurrency semaphores.</li>
 *   <li>Drains in-flight messages gracefully during {@link #stop(Duration)} before closing broker consumers.</li>
 * </ul>
 */
public final class NatsEventConsumerContainer {

    private static final Logger log = LoggerFactory.getLogger(NatsEventConsumerContainer.class);
    private static final int STREAM_NOT_FOUND_ERR_CODE = 10059;
    private static final String HEADER_DLQ_REASON = "cvp-dlq-reason";
    private static final String HEADER_DLQ_ORIGINAL_SUBJECT = "cvp-dlq-original-subject";

    private final Connection connection;
    private final NatsCloudEventCodec codec;
    private final EventHandlerDispatcher dispatcher;
    private final ContentMode dlqContentMode;
    private final StorageType defaultStreamStorageType;

    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger inFlight = new AtomicInteger(0);

    private final List<Dispatcher> coreDispatchers = new ArrayList<>();
    private final List<MessageConsumer> jetStreamConsumers = new ArrayList<>();
    private ExecutorService virtualExecutor;

    public NatsEventConsumerContainer(
            Connection connection,
            NatsCloudEventCodec codec,
            EventHandlerDispatcher dispatcher,
            ContentMode dlqContentMode,
            StorageType defaultStreamStorageType
    ) {
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.codec = Objects.requireNonNull(codec, "codec must not be null");
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher must not be null");
        this.dlqContentMode = Objects.requireNonNull(dlqContentMode, "dlqContentMode must not be null");
        this.defaultStreamStorageType = Objects.requireNonNull(defaultStreamStorageType, "defaultStreamStorageType must not be null");
    }

    /**
     * Starts all NATS subscriptions and durable JetStream pull consumers for the provided handlers.
     *
     * @param handlers registered handlers targeting {@link CvpEventHandlerDefinition.HandlerType#NATS}
     */
    public void start(List<CvpEventBusHandler> handlers) {
        Objects.requireNonNull(handlers, "handlers must not be null");
        lifecycleLock.lock();
        try {
            if (running.get()) {
                return;
            }
            virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();
            running.set(true);

            for (CvpEventBusHandler handler : handlers) {
                if (handler.getHandlerType() != CvpEventHandlerDefinition.HandlerType.NATS) {
                    continue;
                }
                NatsHandlerConfig config = resolveNatsConfig(handler);
                if (config.durable()) {
                    startDurableConsumer(handler, config);
                } else {
                    startCoreConsumer(handler, config);
                }
            }
            log.info("Started NatsEventConsumerContainer with {} core dispatcher(s) and {} durable JetStream consumer(s)",
                    coreDispatchers.size(), jetStreamConsumers.size());
        } catch (RuntimeException ex) {
            stop(Duration.ofSeconds(5));
            throw ex;
        } finally {
            lifecycleLock.unlock();
        }
    }

    /**
     * Stops accepting new messages, drains in-flight handlers up to {@code drainTimeout}, and closes consumers.
     *
     * @param drainTimeout maximum duration to wait for in-flight handlers to finish
     */
    public void stop(Duration drainTimeout) {
        Objects.requireNonNull(drainTimeout, "drainTimeout must not be null");
        lifecycleLock.lock();
        try {
            if (!running.compareAndSet(true, false)) {
                return;
            }

            // 1. Stop JetStream pull consumers so no new messages are fetched
            for (MessageConsumer consumer : jetStreamConsumers) {
                try {
                    consumer.stop();
                } catch (Exception ex) {
                    log.warn("Error stopping JetStream consumer", ex);
                }
            }

            // 2. Drain Core NATS dispatchers
            for (Dispatcher coreDispatcher : coreDispatchers) {
                try {
                    coreDispatcher.drain(drainTimeout);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    log.warn("Interrupted while draining NATS Core dispatcher");
                } catch (Exception ex) {
                    log.warn("Error draining NATS Core dispatcher", ex);
                }
            }

            // 3. Await in-flight virtual thread tasks
            awaitInFlightDrain(drainTimeout);

            // 4. Close JetStream consumers and virtual executor
            for (MessageConsumer consumer : jetStreamConsumers) {
                try {
                    consumer.close();
                } catch (Exception ex) {
                    log.warn("Error closing JetStream consumer", ex);
                }
            }
            jetStreamConsumers.clear();
            coreDispatchers.clear();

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

            log.info("Stopped NatsEventConsumerContainer cleanly (remaining in-flight={})", inFlight.get());
        } finally {
            lifecycleLock.unlock();
        }
    }

    public boolean isRunning() {
        return running.get();
    }

    public int inFlightCount() {
        return inFlight.get();
    }

    private void startCoreConsumer(CvpEventBusHandler handler, NatsHandlerConfig config) {
        Semaphore concurrencyGuard = new Semaphore(config.concurrency());
        Dispatcher coreDispatcher = connection.createDispatcher(message ->
                submitBounded(concurrencyGuard, () -> handleCoreMessage(handler, config, message)));

        if (config.queueGroupOptional().isPresent()) {
            String queueGroup = config.queueGroupOptional().get();
            coreDispatcher.subscribe(config.resolvedDestination(), queueGroup);
            log.info("Subscribed Core NATS fire-and-forget handler '{}' to subject '{}' (queueGroup='{}', concurrency={})",
                    handler.getClass().getSimpleName(), config.resolvedDestination(), queueGroup, config.concurrency());
        } else {
            coreDispatcher.subscribe(config.resolvedDestination());
            log.info("Subscribed Core NATS fire-and-forget handler '{}' to subject '{}' (concurrency={})",
                    handler.getClass().getSimpleName(), config.resolvedDestination(), config.concurrency());
        }
        coreDispatchers.add(coreDispatcher);
    }

    private void startDurableConsumer(CvpEventBusHandler handler, NatsHandlerConfig config) {
        try {
            if (config.autoProvisionStream()) {
                ensureStreamProvisioned(config);
            }
            StreamContext streamContext = connection.getStreamContext(config.streamName());
            ConsumerContext consumerContext = streamContext.createOrUpdateConsumer(config.consumerConfig());

            Semaphore concurrencyGuard = new Semaphore(config.concurrency());
            ConsumeOptions consumeOptions = ConsumeOptions.builder()
                    .batchSize(Math.max(1, config.concurrency() * 2))
                    .build();

            MessageConsumer consumer = consumerContext.consume(consumeOptions, message ->
                    submitBounded(concurrencyGuard, () -> handleDurableMessage(handler, config, message)));

            jetStreamConsumers.add(consumer);
            log.info("Started NATS JetStream durable Pull consumer '{}' on stream '{}' subject '{}' (concurrency={})",
                    config.durableName(), config.streamName(), config.resolvedDestination(), config.concurrency());
        } catch (IOException | JetStreamApiException ex) {
            throw new EventBusException(
                    "Failed to start NATS JetStream durable consumer '" + config.durableName()
                            + "' on stream '" + config.streamName() + "'", ex);
        }
    }

    private void ensureStreamProvisioned(NatsHandlerConfig config) throws IOException, JetStreamApiException {
        JetStreamManagement jsm = connection.jetStreamManagement();
        Set<String> requiredSubjects = new LinkedHashSet<>();
        requiredSubjects.add(config.resolvedDestination());
        config.resolvedDlqDestination().ifPresent(requiredSubjects::add);

        try {
            StreamInfo existing = jsm.getStreamInfo(config.streamName());
            List<String> currentSubjects = existing.getConfiguration().getSubjects();
            Set<String> merged = new LinkedHashSet<>(currentSubjects);
            if (merged.addAll(requiredSubjects)) {
                StreamConfiguration updated = StreamConfiguration.builder(existing.getConfiguration())
                        .subjects(merged)
                        .build();
                jsm.updateStream(updated);
                log.info("Updated JetStream stream '{}' with subjects {}", config.streamName(), merged);
            }
        } catch (JetStreamApiException ex) {
            if (ex.getApiErrorCode() != STREAM_NOT_FOUND_ERR_CODE) {
                throw ex;
            }
            StreamConfiguration created = StreamConfiguration.builder()
                    .name(config.streamName())
                    .subjects(requiredSubjects)
                    .storageType(defaultStreamStorageType)
                    .build();
            jsm.addStream(created);
            log.info("Auto-provisioned JetStream stream '{}' with subjects {}", config.streamName(), requiredSubjects);
        }
    }

    private void handleCoreMessage(CvpEventBusHandler handler, NatsHandlerConfig config, Message message) {
        try {
            CloudEvent event = codec.decode(message);
            dispatcher.dispatchFireAndForget(handler, event);
        } catch (NonRetryableEventException ex) {
            log.error("Non-retryable error in Core NATS handler '{}' on subject '{}': {}",
                    handler.getClass().getSimpleName(), config.resolvedDestination(), ex.getMessage(), ex);
            routeRawToDlq(config, message, ex.getMessage());
        } catch (RuntimeException ex) {
            log.error("Unhandled error in Core NATS fire-and-forget handler '{}' on subject '{}': {}",
                    handler.getClass().getSimpleName(), config.resolvedDestination(), ex.getMessage(), ex);
        }
    }

    private void handleDurableMessage(CvpEventBusHandler handler, NatsHandlerConfig config, Message message) {
        NatsAckContext ack = new NatsAckContext(message);
        CloudEvent decodedEvent = null;
        try {
            decodedEvent = codec.decode(message);
            dispatcher.dispatchDurable(handler, decodedEvent, ack);
            if (!ack.isAcknowledged()) {
                ack.ack();
            }
        } catch (NonRetryableEventException ex) {
            log.error("Non-retryable poison pill in JetStream handler '{}' on subject '{}': {}",
                    handler.getClass().getSimpleName(), config.resolvedDestination(), ex.getMessage(), ex);
            if (decodedEvent != null) {
                routeEventToDlq(config, decodedEvent, ex.getMessage());
            } else {
                routeRawToDlq(config, message, ex.getMessage());
            }
            ack.term(ex.getMessage());
        } catch (RetryableEventException ex) {
            Duration delay = ex.retryDelay().orElse(config.nakDelay());
            log.warn("Retryable failure in JetStream handler '{}' on subject '{}' — scheduling nack (delay={}): {}",
                    handler.getClass().getSimpleName(), config.resolvedDestination(), delay, ex.getMessage());
            ack.nack(delay);
        } catch (RuntimeException ex) {
            log.error("Unexpected failure in JetStream handler '{}' on subject '{}' — scheduling nack (delay={}): {}",
                    handler.getClass().getSimpleName(), config.resolvedDestination(), config.nakDelay(), ex.getMessage(), ex);
            ack.nack(config.nakDelay());
        }
    }

    private void routeEventToDlq(NatsHandlerConfig config, CloudEvent event, String reason) {
        config.resolvedDlqDestination().ifPresent(dlqDest -> {
            try {
                NatsMessage dlqMsg = codec.encode(dlqDest, event, dlqContentMode);
                Headers headers = dlqMsg.getHeaders() != null ? dlqMsg.getHeaders() : new Headers();
                headers.put(HEADER_DLQ_ORIGINAL_SUBJECT, config.resolvedDestination());
                if (reason != null) {
                    headers.put(HEADER_DLQ_REASON, reason);
                }
                NatsMessage enriched = NatsMessage.builder()
                        .subject(dlqDest)
                        .headers(headers)
                        .data(dlqMsg.getData())
                        .build();
                publishToDlq(enriched, config.durable());
                log.warn("Routed CloudEvent id={} to NATS DLQ '{}'", event.getId(), dlqDest);
            } catch (Exception dlqEx) {
                log.error("Failed to publish CloudEvent id={} to NATS DLQ '{}'", event.getId(), dlqDest, dlqEx);
            }
        });
    }

    private void routeRawToDlq(NatsHandlerConfig config, Message original, String reason) {
        config.resolvedDlqDestination().ifPresent(dlqDest -> {
            try {
                Headers headers = new Headers();
                if (original.getHeaders() != null) {
                    for (String key : original.getHeaders().keySet()) {
                        headers.put(key, original.getHeaders().get(key));
                    }
                }
                headers.put(HEADER_DLQ_ORIGINAL_SUBJECT, original.getSubject());
                if (reason != null) {
                    headers.put(HEADER_DLQ_REASON, reason);
                }
                NatsMessage dlqMsg = NatsMessage.builder()
                        .subject(dlqDest)
                        .headers(headers)
                        .data(original.getData())
                        .build();
                publishToDlq(dlqMsg, config.durable());
                log.warn("Routed malformed NATS message from '{}' to DLQ '{}'", original.getSubject(), dlqDest);
            } catch (Exception dlqEx) {
                log.error("Failed to route malformed message to NATS DLQ '{}'", dlqDest, dlqEx);
            }
        });
    }

    private void publishToDlq(NatsMessage dlqMsg, boolean preferJetStream) throws IOException, JetStreamApiException {
        if (preferJetStream) {
            JetStream js = connection.jetStream();
            js.publish(dlqMsg);
        } else {
            connection.publish(dlqMsg);
        }
    }

    private void submitBounded(Semaphore guard, Runnable task) {
        if (!running.get()) {
            return;
        }
        try {
            guard.acquire();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return;
        }
        inFlight.incrementAndGet();
        virtualExecutor.execute(() -> {
            try {
                task.run();
            } finally {
                inFlight.decrementAndGet();
                guard.release();
            }
        });
    }

    private void awaitInFlightDrain(Duration timeout) {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        while (inFlight.get() > 0 && System.nanoTime() < deadlineNanos) {
            try {
                Thread.sleep(25);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private static NatsHandlerConfig resolveNatsConfig(CvpEventBusHandler handler) {
        Objects.requireNonNull(handler.getConfigCustomizer(),
                "Handler " + handler.getClass().getName() + " must return a non-null CvpHandlerConfigCustomizer");
        HandlerConfig applied = handler.getConfigCustomizer().apply();
        if (applied instanceof NatsHandlerConfig natsConfig) {
            return natsConfig;
        }
        throw new EventBusException(
                "Handler " + handler.getClass().getName() + " declared HandlerType.NATS but customizer returned "
                        + (applied != null ? applied.getClass().getName() : "null"));
    }
}
