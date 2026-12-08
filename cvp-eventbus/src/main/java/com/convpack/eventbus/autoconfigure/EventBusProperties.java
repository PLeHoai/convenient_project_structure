package com.convpack.eventbus.autoconfigure;

import com.convpack.eventbus.api.ContentMode;
import com.convpack.eventbus.api.CvpEventHandlerDefinition;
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
 * Validated Spring Boot configuration properties for {@code cvp-eventbus}.
 *
 * <p>Bound under the {@code cvp.eventbus} prefix in {@code application.yaml}.
 */
@Validated
@ConfigurationProperties(prefix = "cvp.eventbus")
public record EventBusProperties(
        @DefaultValue("true") boolean enabled,
        @NotNull @DefaultValue("NATS") CvpEventHandlerDefinition.HandlerType defaultBroker,
        @Valid @NotNull @DefaultValue CloudEventsProperties cloudevents,
        @Valid @NotNull @DefaultValue NatsProperties nats,
        @Valid @NotNull @DefaultValue ConsoleProperties console
) {

    /**
     * CloudEvents v1.0 envelope defaults.
     *
     * @param source      default CloudEvents {@code source} URI
     * @param contentMode default transport binding mode ({@link ContentMode#BINARY} or {@link ContentMode#STRUCTURED})
     */
    public record CloudEventsProperties(
            @NotNull @DefaultValue("urn:convpack:application") URI source,
            @NotNull @DefaultValue("BINARY") ContentMode contentMode
    ) {
    }

    /**
     * NATS Core and JetStream connection settings.
     *
     * @param enabled                  whether NATS auto-configuration is active
     * @param servers                  list of NATS server URLs (e.g. {@code nats://localhost:4222})
     * @param connectionName           logical client connection name shown in NATS monitoring
     * @param connectionTimeout        timeout for establishing initial NATS connection
     * @param reconnectWait            wait interval between reconnect attempts
     * @param maxReconnects            maximum reconnect attempts ({@code -1} for unlimited)
     * @param username                 optional NATS username
     * @param password                 optional NATS password
     * @param token                    optional NATS auth token
     * @param defaultStreamStorageType storage type for auto-provisioned JetStream streams ({@code File} or {@code Memory})
     * @param shutdownDrainTimeout     graceful drain timeout for in-flight handlers during shutdown
     */
    public record NatsProperties(
            @DefaultValue("true") boolean enabled,
            @NotEmpty @DefaultValue("nats://localhost:4222") List<@NotBlank String> servers,
            @NotBlank @DefaultValue("cvp-eventbus") String connectionName,
            @NotNull @DefaultValue("10s") Duration connectionTimeout,
            @NotNull @DefaultValue("2s") Duration reconnectWait,
            @DefaultValue("-1") int maxReconnects,
            String username,
            String password,
            String token,
            @NotNull @DefaultValue("File") StorageType defaultStreamStorageType,
            @NotNull @DefaultValue("15s") Duration shutdownDrainTimeout
    ) {
        public NatsProperties {
            servers = servers != null ? List.copyOf(servers) : List.of("nats://localhost:4222");
        }
    }

    /**
     * Local/development Console event bus settings.
     *
     * @param enabled whether the in-JVM Console event bus is active
     */
    public record ConsoleProperties(
            @DefaultValue("true") boolean enabled
    ) {
    }
}
