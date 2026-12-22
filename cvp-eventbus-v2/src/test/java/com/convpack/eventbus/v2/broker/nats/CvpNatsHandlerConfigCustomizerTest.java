package com.convpack.eventbus.v2.broker.nats;

import com.convpack.eventbus.v2.api.CvpBrokerType;
import com.convpack.eventbus.v2.api.CvpEventBusHandlerConfigCustomizer;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventBusSubjects;
import com.convpack.eventbus.v2.api.CvpEventHandler;
import com.convpack.eventbus.v2.api.exception.CvpInvalidEventHandlerException;
import com.convpack.eventbus.v2.validation.HandlerContractValidator;
import io.cloudevents.CloudEvent;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.DeliverPolicy;
import io.nats.client.api.PriorityPolicy;
import io.nats.client.api.ReplayPolicy;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CvpNatsHandlerConfigCustomizerTest {

    @Test
    void toConsumerConfigurationMapsAllFullJnatsOptionsAndEnforcesExplicitAck() {
        CvpNatsHandlerConfigCustomizer customizer = CvpNatsHandlerConfigCustomizer.builder()
                .streamName("CVP_ORDERS")
                .durableName("order-billing-worker")
                .description("Processes order created events")
                .deliverPolicy(DeliverPolicy.All)
                .ackWait(Duration.ofSeconds(45))
                .maxDeliver(5)
                .maxAckPending(2500L)
                .replayPolicy(ReplayPolicy.Instant)
                .maxPullWaiting(256L)
                .maxBatch(100L)
                .maxBytes(1024L * 1024L)
                .maxExpires(Duration.ofSeconds(10))
                .inactiveThreshold(Duration.ofHours(2))
                .numReplicas(3)
                .memStorage(false)
                .headersOnly(false)
                .backOff(List.of(Duration.ofSeconds(2), Duration.ofSeconds(10), Duration.ofSeconds(30)))
                .metadata(Map.of("team", "orders", "tier", "critical"))
                .priorityPolicy(PriorityPolicy.Overflow)
                .priorityGroups(List.of("primary", "overflow"))
                .nakDelay(Duration.ofSeconds(3))
                .heartbeatInterval(Duration.ofSeconds(12))
                .build();

        ConsumerConfiguration cc = customizer.toConsumerConfiguration(
                "order-billing-worker",
                "cvp.orders.created",
                3,
                Duration.ofSeconds(30),
                1000L
        );

        assertThat(cc.getDurable()).isEqualTo("order-billing-worker");
        assertThat(cc.getFilterSubject()).isEqualTo("cvp.orders.created");
        assertThat(cc.getDescription()).isEqualTo("Processes order created events");
        assertThat(cc.getAckPolicy()).isEqualTo(AckPolicy.Explicit);
        assertThat(cc.getDeliverPolicy()).isEqualTo(DeliverPolicy.All);
        assertThat(cc.getAckWait()).isEqualTo(Duration.ofSeconds(45));
        assertThat(cc.getMaxDeliver()).isEqualTo(5L);
        assertThat(cc.getMaxAckPending()).isEqualTo(2500L);
        assertThat(cc.getReplayPolicy()).isEqualTo(ReplayPolicy.Instant);
        assertThat(cc.getMaxPullWaiting()).isEqualTo(256L);
        assertThat(cc.getMaxBatch()).isEqualTo(100L);
        assertThat(cc.getMaxBytes()).isEqualTo(1024L * 1024L);
        assertThat(cc.getMaxExpires()).isEqualTo(Duration.ofSeconds(10));
        assertThat(cc.getInactiveThreshold()).isEqualTo(Duration.ofHours(2));
        assertThat(cc.getNumReplicas()).isEqualTo(3);
        assertThat(cc.isMemStorage()).isFalse();
        assertThat(cc.isHeadersOnly()).isFalse();
        assertThat(cc.getBackoff()).containsExactly(
                Duration.ofSeconds(2), Duration.ofSeconds(10), Duration.ofSeconds(30));
        assertThat(cc.getMetadata()).containsEntry("team", "orders").containsEntry("tier", "critical");
        assertThat(cc.getPriorityPolicy()).isEqualTo(PriorityPolicy.Overflow);
        assertThat(cc.getPriorityGroups()).containsExactly("primary", "overflow");
        assertThat(customizer.effectiveMaxDeliver(3)).isEqualTo(5);
        assertThat(customizer.effectiveNakDelay(Duration.ofSeconds(2))).isEqualTo(Duration.ofSeconds(3));
    }

    @Test
    void rejectsNonExplicitAckPolicyAndPushDeliverSubjectOnDurablePull() {
        CvpNatsHandlerConfigCustomizer badAck = CvpNatsHandlerConfigCustomizer.builder()
                .ackPolicy(AckPolicy.None)
                .build();

        assertThatThrownBy(badAck::validateForDurablePull)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("AckPolicy.Explicit");

        CvpNatsHandlerConfigCustomizer badPush = CvpNatsHandlerConfigCustomizer.builder()
                .deliverSubject("legacy.push.inbox")
                .build();

        assertThatThrownBy(badPush::validateForDurablePull)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("deliverSubject");
    }

    @Test
    void rejectsInvalidCustomizerCombinationsAndMismatchedBrokerType() {
        CvpNatsHandlerConfigCustomizer missingGroups = CvpNatsHandlerConfigCustomizer.builder()
                .priorityPolicy(PriorityPolicy.Overflow)
                .build();
        assertThatThrownBy(missingGroups::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("priorityGroups");

        CvpEventHandler mismatchedHandler = new CvpEventHandler() {
            @Override
            public CvpBrokerType handlerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public CvpEventBusSubject subject() {
                return CvpEventBusSubjects.from("cvp.orders.created");
            }

            @Override
            public CvpEventBusHandlerConfigCustomizer configCustomizer() {
                return () -> CvpBrokerType.KAFKA;
            }

            @Override
            public List<CloudEvent> handle(List<CloudEvent> events) {
                return null;
            }
        };

        assertThatThrownBy(() -> HandlerContractValidator.validate(mismatchedHandler))
                .isInstanceOf(CvpInvalidEventHandlerException.class)
                .hasMessageContaining("KAFKA");
    }

    @Test
    void resolvesPartitionedDurableNameAndWildcardSubjectCoverage() {
        CvpNatsHandlerConfigCustomizer customizer = CvpNatsHandlerConfigCustomizer.builder()
                .durableName("orders-worker")
                .build();

        assertThat(customizer.resolveDurableName("default", 0, 1)).isEqualTo("orders-worker");
        assertThat(customizer.resolveDurableName("default", 2, 4)).isEqualTo("orders-worker-p2");

        List<String> wildcardStream = List.of("cvp.orders.>");
        assertThat(NatsSubjectMapper.isCoveredBy("cvp.orders.created.partition.0", wildcardStream)).isTrue();
        assertThat(NatsSubjectMapper.isCoveredBy("cvp.orders.created.dlq", wildcardStream)).isTrue();
        assertThat(NatsSubjectMapper.isCoveredBy("cvp.payments.settled", wildcardStream)).isFalse();

        List<String> singleTokenWildcard = List.of("cvp.orders.*");
        assertThat(NatsSubjectMapper.isCoveredBy("cvp.orders.created", singleTokenWildcard)).isTrue();
        assertThat(NatsSubjectMapper.isCoveredBy("cvp.orders.created.partition.0", singleTokenWildcard)).isFalse();
    }
}
