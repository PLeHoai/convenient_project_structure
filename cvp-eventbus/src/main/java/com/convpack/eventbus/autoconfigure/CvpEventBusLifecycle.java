package com.convpack.eventbus.autoconfigure;

import com.convpack.eventbus.api.CvpEventBusHandler;
import com.convpack.eventbus.broker.console.ConsoleEventBus;
import com.convpack.eventbus.broker.nats.NatsEventConsumerContainer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Spring {@link SmartLifecycle} coordinator that registers discovered {@link CvpEventBusHandler}
 * beans across configured broker containers at startup and drains in-flight events gracefully
 * before broker connections close at shutdown.
 */
public final class CvpEventBusLifecycle implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(CvpEventBusLifecycle.class);
    private static final int LIFECYCLE_PHASE = Integer.MAX_VALUE - 100;

    private final List<CvpEventBusHandler> handlers;
    private final NatsEventConsumerContainer natsContainer;
    private final ConsoleEventBus consoleEventBus;
    private final Duration shutdownDrainTimeout;

    private final ReentrantLock lock = new ReentrantLock();
    private final AtomicBoolean running = new AtomicBoolean(false);

    public CvpEventBusLifecycle(
            List<CvpEventBusHandler> handlers,
            NatsEventConsumerContainer natsContainer,
            ConsoleEventBus consoleEventBus,
            Duration shutdownDrainTimeout
    ) {
        this.handlers = List.copyOf(Objects.requireNonNull(handlers, "handlers must not be null"));
        this.natsContainer = natsContainer;
        this.consoleEventBus = consoleEventBus;
        this.shutdownDrainTimeout = Objects.requireNonNull(shutdownDrainTimeout, "shutdownDrainTimeout must not be null");
    }

    @Override
    public void start() {
        lock.lock();
        try {
            if (running.get()) {
                return;
            }
            log.info("Starting CvpEventBusLifecycle with {} registered handler bean(s)", handlers.size());
            if (consoleEventBus != null) {
                consoleEventBus.registerHandlers(handlers);
            }
            if (natsContainer != null) {
                natsContainer.start(handlers);
            }
            running.set(true);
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
            log.info("Stopping CvpEventBusLifecycle (drainTimeout={})", shutdownDrainTimeout);
            if (natsContainer != null) {
                natsContainer.stop(shutdownDrainTimeout);
            }
            if (consoleEventBus != null) {
                consoleEventBus.clear();
            }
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
}
