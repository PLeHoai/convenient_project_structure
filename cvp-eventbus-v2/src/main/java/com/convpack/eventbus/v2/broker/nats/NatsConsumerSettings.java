package com.convpack.eventbus.v2.broker.nats;

import com.convpack.eventbus.v2.api.CvpContentMode;
import io.nats.client.api.StorageType;

import java.time.Duration;
import java.util.Objects;

/**
 * Immutable runtime tuning settings shared by {@link NatsDurableEventConsumerManager}
 * and {@link NatsNonDurableEventConsumerManager}.
 *
 * @param defaultStreamStorageType JetStream storage type for auto-provisioned streams ({@code File} or {@code Memory})
 * @param dlqCvpContentMode           CloudEvents content mode used when forwarding failed events to DLQ
 * @param ackWait                  JetStream ack wait timeout before redelivery
 * @param nakDelay                 default redelivery delay applied on {@code nak}
 * @param fetchTimeout             pull/poll fetch wait timeout per batch cycle
 * @param batchWindow              micro-batch accumulation window for non-durable Core NATS consumers
 * @param heartbeatInterval        periodic {@code inProgress()} heartbeat interval while batches execute
 * @param consumerRegenBackoff     backoff delay before re-provisioning an eliminated/disconnected consumer
 */
public record NatsConsumerSettings(
        StorageType defaultStreamStorageType,
        CvpContentMode dlqCvpContentMode,
        Duration ackWait,
        Duration nakDelay,
        Duration fetchTimeout,
        Duration batchWindow,
        Duration heartbeatInterval,
        Duration consumerRegenBackoff
) {

    public NatsConsumerSettings {
        Objects.requireNonNull(defaultStreamStorageType, "defaultStreamStorageType must not be null");
        Objects.requireNonNull(dlqCvpContentMode, "dlqContentMode must not be null");
        Objects.requireNonNull(ackWait, "ackWait must not be null");
        Objects.requireNonNull(nakDelay, "nakDelay must not be null");
        Objects.requireNonNull(fetchTimeout, "fetchTimeout must not be null");
        Objects.requireNonNull(batchWindow, "batchWindow must not be null");
        Objects.requireNonNull(heartbeatInterval, "heartbeatInterval must not be null");
        Objects.requireNonNull(consumerRegenBackoff, "consumerRegenBackoff must not be null");

        if (ackWait.isZero() || ackWait.isNegative()) {
            throw new IllegalArgumentException("ackWait must be positive");
        }
        if (nakDelay.isNegative()) {
            throw new IllegalArgumentException("nakDelay must not be negative");
        }
        if (fetchTimeout.isZero() || fetchTimeout.isNegative()) {
            throw new IllegalArgumentException("fetchTimeout must be positive");
        }
        if (batchWindow.isNegative()) {
            throw new IllegalArgumentException("batchWindow must not be negative");
        }
        if (heartbeatInterval.isZero() || heartbeatInterval.isNegative()) {
            throw new IllegalArgumentException("heartbeatInterval must be positive");
        }
        if (consumerRegenBackoff.isNegative()) {
            throw new IllegalArgumentException("consumerRegenBackoff must not be negative");
        }
    }

    /**
     * Production-ready defaults for NATS consumer managers.
     */
    public static NatsConsumerSettings defaults() {
        return new NatsConsumerSettings(
                StorageType.File,
                CvpContentMode.BINARY,
                Duration.ofSeconds(30),
                Duration.ofSeconds(2),
                Duration.ofMillis(500),
                Duration.ofMillis(50),
                Duration.ofSeconds(10),
                Duration.ofMillis(500)
        );
    }

    /**
     * Computes a safe effective heartbeat interval strictly smaller than {@link #ackWait}.
     */
    public Duration effectiveHeartbeatInterval() {
        long halfAckWaitMs = Math.max(50L, ackWait.toMillis() / 2L);
        long configuredMs = Math.max(50L, heartbeatInterval.toMillis());
        return Duration.ofMillis(Math.min(configuredMs, halfAckWaitMs));
    }
}
