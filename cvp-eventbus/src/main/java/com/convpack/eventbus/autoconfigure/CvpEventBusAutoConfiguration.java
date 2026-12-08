package com.convpack.eventbus.autoconfigure;

import com.convpack.eventbus.api.CloudEventFactory;
import com.convpack.eventbus.api.CvpEventBusHandler;
import com.convpack.eventbus.api.CvpEventPublisher;
import com.convpack.eventbus.api.EventSerializer;
import com.convpack.eventbus.broker.console.ConsoleEventBus;
import com.convpack.eventbus.broker.nats.NatsCloudEventCodec;
import com.convpack.eventbus.broker.nats.NatsEventConsumerContainer;
import com.convpack.eventbus.broker.nats.NatsEventPublisher;
import com.convpack.eventbus.dispatch.EventHandlerDispatcher;
import com.convpack.eventbus.serializer.CompositeEventSerializer;
import com.convpack.eventbus.serializer.JsonEventSerializer;
import com.convpack.eventbus.serializer.ProtobufEventSerializer;
import com.convpack.proto.ProtoCodec;
import com.convpack.proto.ProtoParserRegistry;
import com.convpack.proto.ProtoSchemaResolver;
import io.nats.client.Connection;
import io.nats.client.ConnectionListener;
import io.nats.client.ErrorListener;
import io.nats.client.Nats;
import io.nats.client.Options;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Spring Boot auto-configuration for {@code cvp-eventbus}.
 *
 * <p>Wires {@code cvp-proto} runtime helpers, JSON (Jackson 3) and Protobuf {@link EventSerializer}s,
 * {@link CloudEventFactory}, NATS Core/JetStream and Console adapters, and {@link CvpEventBusLifecycle}.
 * All beans use {@link ConditionalOnMissingBean} so consuming applications can override any component.
 */
@AutoConfiguration
@EnableConfigurationProperties(EventBusProperties.class)
@ConditionalOnProperty(prefix = "cvp.eventbus", name = "enabled", havingValue = "true", matchIfMissing = true)
public class CvpEventBusAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(CvpEventBusAutoConfiguration.class);

    @Bean
    @ConditionalOnClass(ProtoParserRegistry.class)
    @ConditionalOnMissingBean
    public ProtoParserRegistry protoParserRegistry() {
        return ProtoParserRegistry.getDefault();
    }

    @Bean
    @ConditionalOnClass(ProtoSchemaResolver.class)
    @ConditionalOnMissingBean
    public ProtoSchemaResolver protoSchemaResolver() {
        return ProtoSchemaResolver.getDefault();
    }

    @Bean
    @ConditionalOnClass(ProtoCodec.class)
    @ConditionalOnMissingBean
    public ProtoCodec protoCodec(ProtoParserRegistry parserRegistry) {
        return new ProtoCodec(parserRegistry);
    }

    @Bean
    @ConditionalOnClass(ProtoCodec.class)
    @ConditionalOnMissingBean
    public ProtobufEventSerializer protobufEventSerializer(
            ProtoCodec protoCodec,
            ProtoSchemaResolver schemaResolver
    ) {
        return new ProtobufEventSerializer(protoCodec, schemaResolver);
    }

    @Bean
    @ConditionalOnClass(ObjectMapper.class)
    @ConditionalOnMissingBean
    public JsonEventSerializer jsonEventSerializer(ObjectProvider<ObjectMapper> objectMapperProvider) {
        ObjectMapper mapper = objectMapperProvider.getIfAvailable(() -> JsonMapper.builder().build());
        return new JsonEventSerializer(mapper);
    }

    @Bean
    @Primary
    @ConditionalOnMissingBean(CompositeEventSerializer.class)
    public CompositeEventSerializer compositeEventSerializer(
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
    public CloudEventFactory cloudEventFactory(
            EventBusProperties properties,
            CompositeEventSerializer serializer,
            ObjectProvider<Clock> clockProvider
    ) {
        Clock clock = clockProvider.getIfAvailable(Clock::systemUTC);
        Supplier<String> idGenerator = () -> UUID.randomUUID().toString();
        return new CloudEventFactory(properties.cloudevents().source(), serializer, idGenerator, clock);
    }

    @Bean
    @ConditionalOnMissingBean
    public EventHandlerDispatcher eventHandlerDispatcher(CompositeEventSerializer serializer) {
        return new EventHandlerDispatcher(serializer);
    }

    @Bean
    @ConditionalOnMissingBean
    public CvpEventBusLifecycle cvpEventBusLifecycle(
            ObjectProvider<CvpEventBusHandler> handlersProvider,
            ObjectProvider<NatsEventConsumerContainer> natsContainerProvider,
            ObjectProvider<ConsoleEventBus> consoleBusProvider,
            EventBusProperties properties
    ) {
        List<CvpEventBusHandler> handlers = handlersProvider.orderedStream().toList();
        return new CvpEventBusLifecycle(
                handlers,
                natsContainerProvider.getIfAvailable(),
                consoleBusProvider.getIfAvailable(),
                properties.nats().shutdownDrainTimeout()
        );
    }

    /**
     * NATS Core &amp; JetStream auto-configuration.
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(Connection.class)
    @ConditionalOnProperty(prefix = "cvp.eventbus.nats", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class NatsAutoConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public NatsCloudEventCodec natsCloudEventCodec(CompositeEventSerializer serializer) {
            return new NatsCloudEventCodec(serializer);
        }

        @Bean(destroyMethod = "close")
        @ConditionalOnMissingBean
        public Connection natsConnection(EventBusProperties properties) throws IOException, InterruptedException {
            EventBusProperties.NatsProperties nats = properties.nats();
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

        @Bean
        @Primary
        @ConditionalOnProperty(prefix = "cvp.eventbus", name = "default-broker", havingValue = "NATS", matchIfMissing = true)
        @ConditionalOnMissingBean(name = "natsEventPublisher")
        public NatsEventPublisher natsEventPublisher(
                Connection connection,
                NatsCloudEventCodec codec,
                CloudEventFactory eventFactory,
                EventBusProperties properties
        ) {
            return new NatsEventPublisher(
                    connection,
                    codec,
                    eventFactory,
                    properties.cloudevents().contentMode()
            );
        }

        @Bean
        @ConditionalOnMissingBean
        public NatsEventConsumerContainer natsEventConsumerContainer(
                Connection connection,
                NatsCloudEventCodec codec,
                EventHandlerDispatcher dispatcher,
                EventBusProperties properties
        ) {
            return new NatsEventConsumerContainer(
                    connection,
                    codec,
                    dispatcher,
                    properties.cloudevents().contentMode(),
                    properties.nats().defaultStreamStorageType()
            );
        }
    }

    /**
     * Console in-JVM event bus auto-configuration.
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "cvp.eventbus.console", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class ConsoleAutoConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public ConsoleEventBus consoleEventBus(
                CloudEventFactory eventFactory,
                EventHandlerDispatcher dispatcher
        ) {
            return new ConsoleEventBus(eventFactory, dispatcher);
        }

        @Bean
        @ConditionalOnMissingBean(CvpEventPublisher.class)
        public CvpEventPublisher fallbackConsoleEventPublisher(ConsoleEventBus consoleEventBus) {
            return consoleEventBus;
        }
    }
}
