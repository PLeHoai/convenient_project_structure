package com.convpack.eventbus.v2.autoconfigure;

import com.convpack.eventbus.v2.api.CvpContentMode;
import io.nats.client.api.StorageType;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import java.net.URI;
import java.time.Duration;
import java.util.List;

/**
 * Validated Spring Boot configuration properties for {@code cvp-eventbus-v2}.
 *
 * <p>Bound under the {@code cvp.eventbus} prefix in {@code application.yaml}.
 */
@Validated
@ConfigurationProperties(prefix = "cvp.eventbus")
public record EventBusV2Properties(
        @DefaultValue("true") boolean enabled,
        @Valid @NotNull @DefaultValue CloudEventsProperties cloudevents,
        @Valid @NotNull @DefaultValue IdempotencyProperties idempotency,
        @Valid @NotNull @DefaultValue NatsProperties nats
) {

    /**
     * Built-in idempotency store backend selection (overridden automatically whenever a
     * {@link com.convpack.eventbus.v2.idempotency.CvpEventBusIdempotencyCustomStore} bean is registered).
     */
    public enum IdempotencyStoreType {
        IN_MEMORY,
        NATS_KV,
        REDIS
    }

    /**
     * CloudEvents v1.0 defaults.
     */
    public record CloudEventsProperties(
            @NotNull @DefaultValue("urn:convpack:application") URI source,
            @NotNull @DefaultValue("BINARY") CvpContentMode cvpContentMode
    ) {
    }

    /**
     * Two-phase idempotency store configuration.
     */
    public record IdempotencyProperties(
            @NotNull @DefaultValue("IN_MEMORY") IdempotencyStoreType type,
            @NotNull @DefaultValue("24h") Duration defaultTtl,
            @NotBlank @DefaultValue("cvp_eventbus_idempotency") String natsKvBucket,
            @NotBlank @DefaultValue("cvp:eventbus:idem:") String redisKeyPrefix
    ) {
    }

    /**
     * NATS Core and JetStream connection &amp; consumer runtime settings.
     */
    public record NatsProperties(
            @DefaultValue("true") boolean enabled,
            @NotEmpty @DefaultValue("nats://localhost:4222") List<@NotBlank String> servers,
            @NotBlank @DefaultValue("cvp-eventbus-v2") String connectionName,
            @NotNull @DefaultValue("10s") Duration connectionTimeout,
            @NotNull @DefaultValue("2s") Duration reconnectWait,
            @DefaultValue("-1") int maxReconnects,
            String username,
            String password,
            String token,
            @NotNull @DefaultValue("File") StorageType defaultStreamStorageType,
            @NotNull @DefaultValue("30s") Duration ackWait,
            @NotNull @DefaultValue("2s") Duration nakDelay,
            @NotNull @DefaultValue("500ms") Duration fetchTimeout,
            @NotNull @DefaultValue("50ms") Duration batchWindow,
            @NotNull @DefaultValue("10s") Duration heartbeatInterval,
            @NotNull @DefaultValue("500ms") Duration consumerRegenBackoff,
            @NotNull @DefaultValue("15s") Duration shutdownDrainTimeout
    ) {
        public NatsProperties {
            servers = servers != null ? List.copyOf(servers) : List.of("nats://localhost:4222");
        }
    }
}
