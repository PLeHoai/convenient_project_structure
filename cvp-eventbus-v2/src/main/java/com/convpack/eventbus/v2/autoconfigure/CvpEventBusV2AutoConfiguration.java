package com.convpack.eventbus.v2.autoconfigure;

import com.convpack.eventbus.v2.api.CvpCloudEventFactory;
import com.convpack.eventbus.v2.api.CvpEventBusDurableStreamInitializer;
import com.convpack.eventbus.v2.api.CvpEventBusStreamInitializerManager;
import com.convpack.eventbus.v2.api.CvpEventHandler;
import com.convpack.eventbus.v2.api.EventConsumerManager;
import com.convpack.eventbus.v2.api.EventSerializer;
import com.convpack.eventbus.v2.broker.nats.CvpNatsStreamInitializerManager;
import com.convpack.eventbus.v2.broker.nats.NatsCloudEventCodec;
import com.convpack.eventbus.v2.broker.nats.NatsConsumerSettings;
import com.convpack.eventbus.v2.broker.nats.NatsDurableEventConsumerManager;
import com.convpack.eventbus.v2.broker.nats.NatsEventPublisher;
import com.convpack.eventbus.v2.broker.nats.NatsNonDurableEventConsumerManager;
import com.convpack.eventbus.v2.idempotency.CvpEventBusIdempotencyCustomStore;
import com.convpack.eventbus.v2.idempotency.CvpEventBusIdempotencyStore;
import com.convpack.eventbus.v2.idempotency.InMemoryIdempotencyStore;
import com.convpack.eventbus.v2.idempotency.NatsKvIdempotencyStore;
import com.convpack.eventbus.v2.idempotency.RedisIdempotencyStore;
import com.convpack.eventbus.v2.serializer.CompositeEventSerializer;
import com.convpack.eventbus.v2.serializer.JsonEventSerializer;
import com.convpack.eventbus.v2.serializer.ProtobufEventSerializer;
import com.convpack.proto.ProtoCodec;
import com.convpack.proto.ProtoParserRegistry;
import com.convpack.proto.ProtoSchemaResolver;
import io.nats.client.Connection;
import io.nats.client.ConnectionListener;
import io.nats.client.ErrorListener;
import io.nats.client.Nats;
import io.nats.client.Options;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.StringRedisTemplate;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Spring Boot auto-configuration for {@code cvp-eventbus-v2} (NATS.io first release).
 *
 * <p>Idempotency store resolution order:
 * <ol>
 *   <li>User-supplied {@link CvpEventBusIdempotencyCustomStore} bean (highest precedence).</li>
 *   <li>Configured built-in backend via {@code cvp.eventbus.idempotency.type} ({@code NATS_KV} or {@code REDIS}).</li>
 *   <li>Default fallback: {@link InMemoryIdempotencyStore}.</li>
 * </ol>
 */
@Slf4j
@AutoConfiguration
@EnableConfigurationProperties(EventBusV2Properties.class)
@ConditionalOnProperty(prefix = "cvp.eventbus", name = "enabled", havingValue = "true", matchIfMissing = true)
public class CvpEventBusV2AutoConfiguration {

    // -------------------------------------------------------------------------
    // Serialization & CvpCloudEventFactory
    // -------------------------------------------------------------------------

    @Bean
    @ConditionalOnClass(ProtoParserRegistry.class)
    @ConditionalOnMissingBean
    public ProtoParserRegistry protoParserRegistryV2() {
        return ProtoParserRegistry.getDefault();
    }

    @Bean
    @ConditionalOnClass(ProtoSchemaResolver.class)
    @ConditionalOnMissingBean
    public ProtoSchemaResolver protoSchemaResolverV2() {
        return ProtoSchemaResolver.getDefault();
    }

    @Bean
    @ConditionalOnClass(ProtoCodec.class)
    @ConditionalOnMissingBean
    public ProtoCodec protoCodecV2(ProtoParserRegistry parserRegistry) {
        return new ProtoCodec(parserRegistry);
    }

    @Bean
    @ConditionalOnClass(ProtoCodec.class)
    @ConditionalOnMissingBean
    public ProtobufEventSerializer protobufEventSerializerV2(
            ProtoCodec protoCodec,
            ProtoSchemaResolver schemaResolver
    ) {
        return new ProtobufEventSerializer(protoCodec, schemaResolver);
    }

    @Bean
    @ConditionalOnClass(ObjectMapper.class)
    @ConditionalOnMissingBean
    public JsonEventSerializer jsonEventSerializerV2(ObjectProvider<ObjectMapper> objectMapperProvider) {
        ObjectMapper mapper = objectMapperProvider.getIfAvailable(() -> JsonMapper.builder().build());
        return new JsonEventSerializer(mapper);
    }

    @Bean
    @Primary
    @ConditionalOnMissingBean(CompositeEventSerializer.class)
    public CompositeEventSerializer compositeEventSerializerV2(
            ObjectProvider<ProtobufEventSerializer> protobufSerializer,
            ObjectProvider<JsonEventSerializer> jsonSerializer,
            ObjectProvider<EventSerializer> customSerializers
    ) {
        List<EventSerializer> ordered = new ArrayList<>();
        protobufSerializer.ifAvailable(ordered::add);
        jsonSerializer.ifAvailable(ordered::add);
        customSerializers.orderedStream()
                .filter(s -> !(s instanceof CompositeEventSerializer)
                        && !(s instanceof ProtobufEventSerializer)
                        && !(s instanceof JsonEventSerializer))
                .forEach(ordered::add);
        return new CompositeEventSerializer(ordered);
    }

    @Bean
    @ConditionalOnMissingBean
    public CvpCloudEventFactory cloudEventFactoryV2(
            EventBusV2Properties properties,
            CompositeEventSerializer serializer,
            ObjectProvider<Clock> clockProvider
    ) {
        Clock clock = clockProvider.getIfAvailable(Clock::systemUTC);
        Supplier<String> idGenerator = () -> UUID.randomUUID().toString();
        return new CvpCloudEventFactory(properties.cloudevents().source(), serializer, idGenerator, clock);
    }

    // -------------------------------------------------------------------------
    // Lifecycle Coordinator
    // -------------------------------------------------------------------------

    @Bean
    @ConditionalOnMissingBean
    public CvpEventBusV2Lifecycle cvpEventBusV2Lifecycle(
            ObjectProvider<CvpEventBusDurableStreamInitializer> streamInitializersProvider,
            ObjectProvider<CvpEventBusStreamInitializerManager> streamInitializerManagersProvider,
            ObjectProvider<CvpEventHandler> handlersProvider,
            ObjectProvider<EventConsumerManager> managersProvider,
            EventBusV2Properties properties
    ) {
        return new CvpEventBusV2Lifecycle(
                streamInitializersProvider.orderedStream().toList(),
                streamInitializerManagersProvider.orderedStream().toList(),
                handlersProvider.orderedStream().toList(),
                managersProvider.orderedStream().toList(),
                properties.nats().shutdownDrainTimeout()
        );
    }

    // -------------------------------------------------------------------------
    // NATS Connection (registered before NATS KV Idempotency Store)
    // -------------------------------------------------------------------------

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(Connection.class)
    @ConditionalOnProperty(prefix = "cvp.eventbus.nats", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class NatsConnectionAutoConfiguration {

        @Bean(destroyMethod = "close")
        @ConditionalOnMissingBean
        public Connection natsConnectionV2(EventBusV2Properties properties) throws IOException, InterruptedException {
            EventBusV2Properties.NatsProperties nats = properties.nats();
            Options.Builder builder = new Options.Builder()
                    .servers(nats.servers().toArray(String[]::new))
                    .connectionName(nats.connectionName())
                    .connectionTimeout(nats.connectionTimeout())
                    .reconnectWait(nats.reconnectWait())
                    .maxReconnects(nats.maxReconnects())
                    .connectionListener((conn, type) -> {
                        if (type == ConnectionListener.Events.CONNECTED
                                || type == ConnectionListener.Events.RECONNECTED) {
                            log.info("NATS connection '{}' state: {}", nats.connectionName(), type);
                        } else {
                            log.warn("NATS connection '{}' state: {}", nats.connectionName(), type);
                        }
                    })
                    .errorListener(new ErrorListener() {
                        @Override
                        public void errorOccurred(Connection conn, String error) {
                            log.error("NATS error on '{}': {}", nats.connectionName(), error);
                        }

                        @Override
                        public void exceptionOccurred(Connection conn, Exception exp) {
                            log.error("NATS exception on '{}'", nats.connectionName(), exp);
                        }

                        @Override
                        public void slowConsumerDetected(Connection conn, io.nats.client.Consumer consumer) {
                            log.warn("NATS slow consumer detected on '{}'", nats.connectionName());
                        }
                    });

            if (nats.token() != null && !nats.token().isBlank()) {
                builder.token(nats.token().toCharArray());
            } else if (nats.username() != null && !nats.username().isBlank()) {
                char[] pass = nats.password() != null ? nats.password().toCharArray() : new char[0];
                builder.userInfo(nats.username().toCharArray(), pass);
            }

            return Nats.connect(builder.build());
        }
    }

    // -------------------------------------------------------------------------
    // Idempotency Store Auto-Configuration (Custom > NATS_KV / REDIS > In-Memory)
    // -------------------------------------------------------------------------

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnMissingBean(CvpEventBusIdempotencyCustomStore.class)
    @ConditionalOnClass(StringRedisTemplate.class)
    @ConditionalOnProperty(prefix = "cvp.eventbus.idempotency", name = "type", havingValue = "REDIS")
    static class RedisIdempotencyAutoConfiguration {

        @Bean
        @ConditionalOnBean(StringRedisTemplate.class)
        @ConditionalOnMissingBean(CvpEventBusIdempotencyStore.class)
        public CvpEventBusIdempotencyStore redisIdempotencyStore(
                StringRedisTemplate redisTemplate,
                EventBusV2Properties properties
        ) {
            return new RedisIdempotencyStore(
                    redisTemplate,
                    properties.idempotency().redisKeyPrefix(),
                    properties.idempotency().defaultTtl()
            );
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnMissingBean(CvpEventBusIdempotencyCustomStore.class)
    @ConditionalOnClass(Connection.class)
    @ConditionalOnProperty(prefix = "cvp.eventbus.idempotency", name = "type", havingValue = "NATS_KV")
    static class NatsKvIdempotencyAutoConfiguration {

        @Bean
        @ConditionalOnProperty(prefix = "cvp.eventbus.nats", name = "enabled", havingValue = "true", matchIfMissing = true)
        @ConditionalOnMissingBean(CvpEventBusIdempotencyStore.class)
        public CvpEventBusIdempotencyStore natsKvIdempotencyStore(
                Connection connection,
                EventBusV2Properties properties
        ) {
            return new NatsKvIdempotencyStore(
                    connection,
                    properties.idempotency().natsKvBucket(),
                    properties.idempotency().defaultTtl(),
                    properties.nats().defaultStreamStorageType()
            );
        }
    }

    @Bean
    @ConditionalOnMissingBean({CvpEventBusIdempotencyCustomStore.class, CvpEventBusIdempotencyStore.class})
    public CvpEventBusIdempotencyStore defaultInMemoryIdempotencyStore(
            EventBusV2Properties properties,
            ObjectProvider<Clock> clockProvider
    ) {
        Clock clock = clockProvider.getIfAvailable(Clock::systemUTC);
        return new InMemoryIdempotencyStore(properties.idempotency().defaultTtl(), clock);
    }

    // -------------------------------------------------------------------------
    // NATS Publisher & Consumer Managers Auto-Configuration
    // -------------------------------------------------------------------------

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(Connection.class)
    @ConditionalOnProperty(prefix = "cvp.eventbus.nats", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class NatsAutoConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public NatsCloudEventCodec natsCloudEventCodecV2(CompositeEventSerializer serializer) {
            return new NatsCloudEventCodec(serializer);
        }

        @Bean
        @ConditionalOnMissingBean
        public NatsConsumerSettings natsConsumerSettingsV2(EventBusV2Properties properties) {
            EventBusV2Properties.NatsProperties nats = properties.nats();
            return new NatsConsumerSettings(
                    nats.defaultStreamStorageType(),
                    properties.cloudevents().cvpContentMode(),
                    nats.ackWait(),
                    nats.nakDelay(),
                    nats.fetchTimeout(),
                    nats.batchWindow(),
                    nats.heartbeatInterval(),
                    nats.consumerRegenBackoff()
            );
        }

        @Bean
        @Primary
        @ConditionalOnMissingBean(NatsEventPublisher.class)
        public NatsEventPublisher natsEventPublisherV2(
                Connection connection,
                NatsCloudEventCodec codec,
                CvpCloudEventFactory eventFactory,
                EventBusV2Properties properties
        ) {
            return new NatsEventPublisher(
                    connection,
                    codec,
                    eventFactory,
                    properties.cloudevents().cvpContentMode()
            );
        }

        @Bean
        @ConditionalOnMissingBean
        public CvpNatsStreamInitializerManager cvpNatsStreamInitializerManager(
                Connection connection,
                EventBusV2Properties properties
        ) {
            return new CvpNatsStreamInitializerManager(
                    connection,
                    properties.nats().defaultStreamStorageType()
            );
        }

        @Bean
        @ConditionalOnMissingBean
        public NatsDurableEventConsumerManager natsDurableEventConsumerManager(
                Connection connection,
                NatsCloudEventCodec codec,
                ObjectProvider<CvpEventBusIdempotencyCustomStore> customStoreProvider,
                ObjectProvider<CvpEventBusIdempotencyStore> storeProvider,
                NatsConsumerSettings settings
        ) {
            CvpEventBusIdempotencyStore effectiveStore = customStoreProvider.getIfAvailable();
            if (effectiveStore == null) {
                effectiveStore = storeProvider.getIfAvailable();
            }
            return new NatsDurableEventConsumerManager(connection, codec, effectiveStore, settings);
        }

        @Bean
        @ConditionalOnMissingBean
        public NatsNonDurableEventConsumerManager natsNonDurableEventConsumerManager(
                Connection connection,
                NatsCloudEventCodec codec,
                ObjectProvider<CvpEventBusIdempotencyCustomStore> customStoreProvider,
                ObjectProvider<CvpEventBusIdempotencyStore> storeProvider,
                NatsConsumerSettings settings
        ) {
            CvpEventBusIdempotencyStore effectiveStore = customStoreProvider.getIfAvailable();
            if (effectiveStore == null) {
                effectiveStore = storeProvider.getObject();
            }
            return new NatsNonDurableEventConsumerManager(connection, codec, effectiveStore, settings);
        }
    }
}
