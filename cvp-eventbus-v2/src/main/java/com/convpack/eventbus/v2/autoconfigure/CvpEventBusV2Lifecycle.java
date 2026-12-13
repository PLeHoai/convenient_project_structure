package com.convpack.eventbus.v2.autoconfigure;

import com.convpack.eventbus.v2.api.CvpEventBusDurableStreamInitializer;
import com.convpack.eventbus.v2.api.CvpEventBusStreamInitializerManager;
import com.convpack.eventbus.v2.api.CvpEventHandler;
import com.convpack.eventbus.v2.api.EventConsumerManager;
import com.convpack.eventbus.v2.validation.HandlerContractValidator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Spring {@link SmartLifecycle} orchestrator for {@code cvp-eventbus-v2}.
 *
 * <p>Ordered two-phase startup:
 * <ol>
 *   <li><strong>Phase 1 — Stream Initialization:</strong> Validates every discovered
 *       {@link CvpEventBusDurableStreamInitializer} bean and executes all
 *       {@link CvpEventBusStreamInitializerManager} beans first so custom JetStream stream
 *       policies (storage, retention, limits, replicas, compression) exist before consumers bind.</li>
 *   <li><strong>Phase 2 — Handler Validation &amp; Consumer Startup:</strong> Validates every
 *       discovered {@link CvpEventHandler} bean (including its optional
 *       {@code configCustomizer()}) via {@link HandlerContractValidator} and starts all
 *       registered {@link EventConsumerManager} beans.</li>
 * </ol>
 *
 * <p>On shutdown, gracefully drains and stops every consumer manager before broker connections close.
 */
public final class CvpEventBusV2Lifecycle implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(CvpEventBusV2Lifecycle.class);
    private static final int LIFECYCLE_PHASE = Integer.MAX_VALUE - 100;

    private final List<CvpEventBusDurableStreamInitializer> streamInitializers;
    private final List<CvpEventBusStreamInitializerManager> streamInitializerManagers;
    private final List<CvpEventHandler> handlers;
    private final List<EventConsumerManager> managers;
    private final Duration shutdownDrainTimeout;

    private final ReentrantLock lock = new ReentrantLock();
    private final AtomicBoolean running = new AtomicBoolean(false);

    public CvpEventBusV2Lifecycle(
            List<CvpEventHandler> handlers,
            List<EventConsumerManager> managers,
            Duration shutdownDrainTimeout
    ) {
        this(List.of(), List.of(), handlers, managers, shutdownDrainTimeout);
    }

    public CvpEventBusV2Lifecycle(
            List<CvpEventBusDurableStreamInitializer> streamInitializers,
            List<CvpEventBusStreamInitializerManager> streamInitializerManagers,
            List<CvpEventHandler> handlers,
            List<EventConsumerManager> managers,
            Duration shutdownDrainTimeout
    ) {
        this.streamInitializers = List.copyOf(
                Objects.requireNonNull(streamInitializers, "streamInitializers must not be null"));
        this.streamInitializerManagers = List.copyOf(
                Objects.requireNonNull(streamInitializerManagers, "streamInitializerManagers must not be null"));
        this.handlers = List.copyOf(Objects.requireNonNull(handlers, "handlers must not be null"));
        this.managers = List.copyOf(Objects.requireNonNull(managers, "managers must not be null"));
        this.shutdownDrainTimeout = Objects.requireNonNull(shutdownDrainTimeout, "shutdownDrainTimeout must not be null");
    }

    @Override
    public void start() {
        lock.lock();
        try {
            if (running.get()) {
                return;
            }

            // Phase 1: Validate and execute declarative durable stream initializers first
            HandlerContractValidator.validateAllStreamInitializers(streamInitializers);
            if (!streamInitializers.isEmpty() && !streamInitializerManagers.isEmpty()) {
                log.info("Phase 1: Initializing {} durable stream declaration(s) across {} stream initializer manager(s)",
                        streamInitializers.size(), streamInitializerManagers.size());
                for (CvpEventBusStreamInitializerManager initManager : streamInitializerManagers) {
                    initManager.initializeStreams(streamInitializers);
                }
            }

            // Phase 2: Validate handlers (+ customizers) and start consumer managers
            HandlerContractValidator.validateAll(handlers);

            log.info("Phase 2: Starting CvpEventBusV2Lifecycle with {} validated handler(s) and {} consumer manager(s)",
                    handlers.size(), managers.size());
            for (EventConsumerManager manager : managers) {
                manager.start(handlers);
            }
            running.set(true);
        } catch (RuntimeException ex) {
            stopManagersSafely();
            throw ex;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void stop() {
        lock.lock();
        try {
            if (!running.compareAndSet(true, false)) {
                return;
            }
            log.info("Stopping CvpEventBusV2Lifecycle (drainTimeout={})", shutdownDrainTimeout);
            stopManagersSafely();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void stop(Runnable callback) {
        stop();
        callback.run();
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return LIFECYCLE_PHASE;
    }

    @Override
    public boolean isAutoStartup() {
        return true;
    }

    private void stopManagersSafely() {
        for (EventConsumerManager manager : managers) {
            try {
                if (manager.isRunning()) {
                    manager.stop(shutdownDrainTimeout);
                }
            } catch (Exception ex) {
                log.warn("Error stopping EventConsumerManager {}", manager.getClass().getSimpleName(), ex);
            }
        }
    }
}
