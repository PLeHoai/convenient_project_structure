package com.convpack.eventbus.broker.console;

import com.convpack.eventbus.api.AckContext;
import com.convpack.eventbus.api.CloudEventFactory;
import com.convpack.eventbus.api.CvpEventBusHandler;
import com.convpack.eventbus.api.CvpEventBusSubject;
import com.convpack.eventbus.api.CvpEventHandlerDefinition;
import com.convpack.eventbus.api.CvpEventPublisher;
import com.convpack.eventbus.api.HandlerConfig;
import com.convpack.eventbus.api.PublishResult;
import com.convpack.eventbus.api.exception.EventBusException;
import com.convpack.eventbus.api.exception.NonRetryableEventException;
import com.convpack.eventbus.api.exception.RetryableEventException;
import com.convpack.eventbus.dispatch.EventHandlerDispatcher;
import com.convpack.eventbus.observability.EventMdcContext;
import io.cloudevents.CloudEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-JVM Console event bus implementing {@link CvpEventPublisher} and local handler dispatch
 * with structured SLF4J logging.
 *
 * <p>Ideal for local development, smoke testing, and services running without an external NATS broker.
 * Never logs raw binary payloads at {@code INFO} level.
 */
public final class ConsoleEventBus implements CvpEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(ConsoleEventBus.class);

    private final CloudEventFactory eventFactory;
    private final EventHandlerDispatcher dispatcher;
    private final ConcurrentMap<String, List<RegisteredConsoleHandler>> subscriptions = new ConcurrentHashMap<>();
    private final AtomicLong sequenceGenerator = new AtomicLong(0);

    public ConsoleEventBus(CloudEventFactory eventFactory, EventHandlerDispatcher dispatcher) {
        this.eventFactory = Objects.requireNonNull(eventFactory, "eventFactory must not be null");
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher must not be null");
    }

    /**
     * Registers all {@link CvpEventHandlerDefinition.HandlerType#CONSOLE} handlers.
     *
     * @param handlers discovered event bus handlers
     */
    public void registerHandlers(List<CvpEventBusHandler> handlers) {
        Objects.requireNonNull(handlers, "handlers must not be null");
        for (CvpEventBusHandler handler : handlers) {
            if (handler.getHandlerType() != CvpEventHandlerDefinition.HandlerType.CONSOLE) {
                continue;
            }
            HandlerConfig applied = Objects.requireNonNull(
                    handler.getConfigCustomizer(),
                    "Handler must provide a non-null CvpHandlerConfigCustomizer").apply();
            if (!(applied instanceof ConsoleHandlerConfig config)) {
                throw new EventBusException(
                        "Console handler returned incompatible HandlerConfig: " + applied.getClass().getName());
            }
            subscriptions.computeIfAbsent(config.resolvedDestination(), ignored -> new CopyOnWriteArrayList<>())
                    .add(new RegisteredConsoleHandler(handler, config));
            log.info("Registered Console handler '{}' on channel '{}' (durable={})",
                    handler.getClass().getSimpleName(), config.resolvedDestination(), config.durable());
        }
    }

    /**
     * Clears all registered in-JVM Console subscriptions.
     */
    public void clear() {
        subscriptions.clear();
    }

    @Override
    public PublishResult publish(CvpEventBusSubject subject, CloudEvent event) {
        return dispatchInternal(subject, event, false);
    }

    @Override
    public PublishResult publish(CvpEventBusSubject subject, String eventType, Object payload) {
        return publish(subject, eventFactory.create(eventType, payload));
    }

    @Override
    public PublishResult publishDurable(CvpEventBusSubject subject, CloudEvent event) {
        return dispatchInternal(subject, event, true);
    }

    @Override
    public PublishResult publishDurable(CvpEventBusSubject subject, String eventType, Object payload) {
        return publishDurable(subject, eventFactory.create(eventType, payload));
    }

    @Override
    public CompletableFuture<PublishResult> publishAsync(CvpEventBusSubject subject, CloudEvent event) {
        return CompletableFuture.supplyAsync(() -> publish(subject, event));
    }

    @Override
    public CompletableFuture<PublishResult> publishAsync(CvpEventBusSubject subject, String eventType, Object payload) {
        return CompletableFuture.supplyAsync(() -> publish(subject, eventType, payload));
    }

    @Override
    public CompletableFuture<PublishResult> publishDurableAsync(CvpEventBusSubject subject, CloudEvent event) {
        return CompletableFuture.supplyAsync(() -> publishDurable(subject, event));
    }

    @Override
    public CompletableFuture<PublishResult> publishDurableAsync(CvpEventBusSubject subject, String eventType, Object payload) {
        return CompletableFuture.supplyAsync(() -> publishDurable(subject, eventType, payload));
    }

    private PublishResult dispatchInternal(CvpEventBusSubject subject, CloudEvent event, boolean durable) {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(event, "event must not be null");
        String channel = ConsoleSubjectMapper.toConsoleChannel(subject);
        long seq = sequenceGenerator.incrementAndGet();

        try (EventMdcContext.Scope ignored = EventMdcContext.open(event)) {
            log.info("[CONSOLE-EVENTBUS] channel='{}' durable={} seq={} id={} type={} source={} contentType={}",
                    channel, durable, seq, event.getId(), event.getType(), event.getSource(), event.getDataContentType());

            List<RegisteredConsoleHandler> handlers = subscriptions.getOrDefault(channel, List.of());
            for (RegisteredConsoleHandler registration : handlers) {
                invokeHandler(registration, event);
            }
        }
        return durable
                ? PublishResult.durableConfirmed(event.getId(), channel, "console-stream", seq)
                : PublishResult.fireAndForget(event.getId(), channel);
    }

    private void invokeHandler(RegisteredConsoleHandler registration, CloudEvent event) {
        ConsoleHandlerConfig config = registration.config();
        CvpEventBusHandler handler = registration.handler();

        if (!config.durable()) {
            try {
                dispatcher.dispatchFireAndForget(handler, event);
            } catch (NonRetryableEventException ex) {
                log.error("[CONSOLE-EVENTBUS] Non-retryable error on channel '{}': {}",
                        config.resolvedDestination(), ex.getMessage(), ex);
                config.dlqSubject().ifPresent(dlq -> dispatchInternal(dlq, event, false));
            } catch (RuntimeException ex) {
                log.error("[CONSOLE-EVENTBUS] Handler error on channel '{}': {}",
                        config.resolvedDestination(), ex.getMessage(), ex);
            }
            return;
        }

        ConsoleAckContext ack = new ConsoleAckContext(config.resolvedDestination(), event.getId());
        try {
            dispatcher.dispatchDurable(handler, event, ack);
            if (!ack.isAcknowledged()) {
                ack.ack();
            }
        } catch (NonRetryableEventException ex) {
            log.error("[CONSOLE-EVENTBUS] Poison pill on durable channel '{}': {}",
                    config.resolvedDestination(), ex.getMessage(), ex);
            config.dlqSubject().ifPresent(dlq -> dispatchInternal(dlq, event, true));
            ack.term(ex.getMessage());
        } catch (RetryableEventException ex) {
            log.warn("[CONSOLE-EVENTBUS] Retryable error on durable channel '{}': {}",
                    config.resolvedDestination(), ex.getMessage());
            ack.nack(ex.retryDelay().orElse(Duration.ZERO));
        } catch (RuntimeException ex) {
            log.error("[CONSOLE-EVENTBUS] Unexpected error on durable channel '{}': {}",
                    config.resolvedDestination(), ex.getMessage(), ex);
            ack.nack();
        }
    }

    private record RegisteredConsoleHandler(CvpEventBusHandler handler, ConsoleHandlerConfig config) {
    }

    private static final class ConsoleAckContext implements AckContext {
        private final String channel;
        private final String eventId;
        private final AtomicBoolean finalized = new AtomicBoolean(false);

        private ConsoleAckContext(String channel, String eventId) {
            this.channel = channel;
            this.eventId = eventId;
        }

        @Override
        public void ack() {
            if (finalized.compareAndSet(false, true)) {
                log.debug("[CONSOLE-EVENTBUS] ACK channel='{}' id={}", channel, eventId);
            }
        }

        @Override
        public void nack() {
            if (finalized.compareAndSet(false, true)) {
                log.debug("[CONSOLE-EVENTBUS] NACK channel='{}' id={}", channel, eventId);
            }
        }

        @Override
        public void nack(Duration delay) {
            if (finalized.compareAndSet(false, true)) {
                log.debug("[CONSOLE-EVENTBUS] NACK(delay={}) channel='{}' id={}", delay, channel, eventId);
            }
        }

        @Override
        public void inProgress() {
            log.debug("[CONSOLE-EVENTBUS] IN_PROGRESS channel='{}' id={}", channel, eventId);
        }

        @Override
        public void term() {
            if (finalized.compareAndSet(false, true)) {
                log.warn("[CONSOLE-EVENTBUS] TERM channel='{}' id={}", channel, eventId);
            }
        }

        @Override
        public void term(String reason) {
            if (finalized.compareAndSet(false, true)) {
                log.warn("[CONSOLE-EVENTBUS] TERM channel='{}' id={} reason='{}'", channel, eventId, reason);
            }
        }

        @Override
        public boolean isAcknowledged() {
            return finalized.get();
        }
    }
}
