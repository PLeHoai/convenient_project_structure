package com.convpack.eventbus.broker.nats;

import com.convpack.eventbus.api.AckContext;
import io.nats.client.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Thread-safe, idempotent {@link AckContext} backed by a NATS JetStream {@link Message}.
 */
public final class NatsAckContext implements AckContext {

    private static final Logger log = LoggerFactory.getLogger(NatsAckContext.class);

    private final Message message;
    private final AtomicBoolean finalized = new AtomicBoolean(false);

    public NatsAckContext(Message message) {
        this.message = Objects.requireNonNull(message, "message must not be null");
    }

    @Override
    public void ack() {
        if (finalized.compareAndSet(false, true)) {
            message.ack();
        }
    }

    @Override
    public void nack() {
        if (finalized.compareAndSet(false, true)) {
            message.nak();
        }
    }

    @Override
    public void nack(Duration delay) {
        Objects.requireNonNull(delay, "delay must not be null");
        if (finalized.compareAndSet(false, true)) {
            if (delay.isZero() || delay.isNegative()) {
                message.nak();
            } else {
                message.nakWithDelay(delay);
            }
        }
    }

    @Override
    public void inProgress() {
        if (!finalized.get()) {
            message.inProgress();
        }
    }

    @Override
    public void term() {
        if (finalized.compareAndSet(false, true)) {
            message.term();
        }
    }

    @Override
    public void term(String reason) {
        if (finalized.compareAndSet(false, true)) {
            log.warn("Terminating NATS JetStream message on subject '{}' due to: {}",
                    message.getSubject(), reason);
            message.term();
        }
    }

    @Override
    public boolean isAcknowledged() {
        return finalized.get();
    }
}
