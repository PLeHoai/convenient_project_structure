package com.convpack.eventbus.broker;

import com.convpack.eventbus.api.CvpEventBusSubject;
import com.convpack.eventbus.api.CvpEventHandlerDefinition;
import com.convpack.eventbus.broker.console.ConsoleHandlerConfig;
import com.convpack.eventbus.broker.console.ConsoleHandlerConfigCustomizer;
import com.convpack.eventbus.broker.kafka.KafkaHandlerConfig;
import com.convpack.eventbus.broker.kafka.KafkaHandlerConfigCustomizer;
import com.convpack.eventbus.broker.nats.NatsHandlerConfig;
import com.convpack.eventbus.broker.nats.NatsHandlerConfigCustomizer;
import com.convpack.eventbus.broker.nats.NatsSubjectMapper;
import io.nats.client.api.AckPolicy;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HandlerConfigCustomizerTest {

    enum OrderSubjects implements CvpEventBusSubject {
        ORDER_CREATED("cvp.orders.created"),
        ORDER_WILDCARD("cvp.orders.>"),
        ORDER_DLQ("cvp.orders.dlq");

        private final String canonical;

        OrderSubjects(String canonical) {
            this.canonical = canonical;
        }

        @Override
        public String canonicalName() {
            return canonical;
        }
    }

    @Test
    void shouldBuildDurableNatsConfigFromSubjectAndCustomizer() {
        NatsHandlerConfigCustomizer customizer = NatsHandlerConfigCustomizer.builder()
                .subject(OrderSubjects.ORDER_CREATED)
                .dlqSubject(OrderSubjects.ORDER_DLQ)
                .durable(true)
                .streamName("CVP_ORDERS")
                .durableName("order-worker")
                .maxDeliver(7)
                .ackWait(Duration.ofSeconds(45))
                .concurrency(4)
                .nativeConsumerCustomizer(builder -> builder.description("Order created JetStream worker"))
                .build();

        NatsHandlerConfig config = customizer.apply();

        assertThat(config.handlerType()).isEqualTo(CvpEventHandlerDefinition.HandlerType.NATS);
        assertThat(config.resolvedDestination()).isEqualTo("cvp.orders.created");
        assertThat(config.resolvedDlqDestination()).contains("cvp.orders.dlq");
        assertThat(config.durable()).isTrue();
        assertThat(config.concurrency()).isEqualTo(4);
        assertThat(config.consumerConfig().getDurable()).isEqualTo("order-worker");
        assertThat(config.consumerConfig().getFilterSubject()).isEqualTo("cvp.orders.created");
        assertThat(config.consumerConfig().getAckPolicy()).isEqualTo(AckPolicy.Explicit);
        assertThat(config.consumerConfig().getMaxDeliver()).isEqualTo(7);
        assertThat(config.consumerConfig().getDescription()).isEqualTo("Order created JetStream worker");
    }

    @Test
    void shouldRejectMissingStreamOrDurableNameWhenDurableNats() {
        NatsHandlerConfigCustomizer missingStream = NatsHandlerConfigCustomizer.builder()
                .subject(OrderSubjects.ORDER_CREATED)
                .durable(true)
                .durableName("worker-1")
                .build();

        assertThatThrownBy(missingStream::apply)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("streamName");
    }

    @Test
    void shouldAllowNatsSubscribeWildcardButRejectPublishWildcard() {
        assertThat(NatsSubjectMapper.toSubscribeSubject(OrderSubjects.ORDER_WILDCARD))
                .isEqualTo("cvp.orders.>");

        assertThatThrownBy(() -> NatsSubjectMapper.toPublishSubject(OrderSubjects.ORDER_WILDCARD))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Wildcard");
    }

    @Test
    void shouldBuildKafkaAndConsoleConfigsFromSameSubjectContract() {
        KafkaHandlerConfig kafkaConfig = KafkaHandlerConfigCustomizer.builder()
                .subject(OrderSubjects.ORDER_CREATED)
                .dlqSubject(OrderSubjects.ORDER_DLQ)
                .groupId("orders-consumer-group")
                .partitions(6)
                .concurrency(3)
                .consumerProperty("max.poll.interval.ms", 300_000)
                .build()
                .apply();

        assertThat(kafkaConfig.handlerType()).isEqualTo(CvpEventHandlerDefinition.HandlerType.KAFKA);
        assertThat(kafkaConfig.resolvedDestination()).isEqualTo("cvp.orders.created");
        assertThat(kafkaConfig.resolvedDlqTopic()).contains("cvp.orders.dlq");
        assertThat(kafkaConfig.groupId()).isEqualTo("orders-consumer-group");
        assertThat(kafkaConfig.consumerProperties()).containsEntry("max.poll.interval.ms", 300_000);

        ConsoleHandlerConfig consoleConfig = ConsoleHandlerConfigCustomizer.builder()
                .subject(OrderSubjects.ORDER_CREATED)
                .durable(false)
                .build()
                .apply();

        assertThat(consoleConfig.handlerType()).isEqualTo(CvpEventHandlerDefinition.HandlerType.CONSOLE);
        assertThat(consoleConfig.resolvedDestination()).isEqualTo("cvp.orders.created");
    }

    @Test
    void shouldRejectWildcardInKafkaTopicMapping() {
        KafkaHandlerConfigCustomizer customizer = KafkaHandlerConfigCustomizer.builder()
                .subject(OrderSubjects.ORDER_WILDCARD)
                .groupId("orders-group")
                .build();

        assertThatThrownBy(customizer::apply)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unsupported characters");
    }
}
