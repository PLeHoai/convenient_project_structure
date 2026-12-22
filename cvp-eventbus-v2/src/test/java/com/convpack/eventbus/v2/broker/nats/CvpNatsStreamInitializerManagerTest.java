package com.convpack.eventbus.v2.broker.nats;

import com.convpack.eventbus.v2.api.CvpBrokerType;
import com.convpack.eventbus.v2.api.CvpEventBusDurableStreamInitializer;
import com.convpack.eventbus.v2.api.CvpEventBusStreamConfigCustomizer;
import com.convpack.eventbus.v2.api.CvpEventBusStreamInitializerManager;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventBusSubjects;
import com.convpack.eventbus.v2.api.CvpEventHandler;
import com.convpack.eventbus.v2.api.EventConsumerManager;
import com.convpack.eventbus.v2.api.exception.CvpInvalidEventHandlerException;
import com.convpack.eventbus.v2.autoconfigure.CvpEventBusV2Lifecycle;
import com.convpack.eventbus.v2.validation.HandlerContractValidator;
import io.cloudevents.CloudEvent;
import io.nats.client.Connection;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamManagement;
import io.nats.client.api.CompressionOption;
import io.nats.client.api.DiscardPolicy;
import io.nats.client.api.RetentionPolicy;
import io.nats.client.api.StorageType;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.api.StreamInfo;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CvpNatsStreamInitializerManagerTest {

    @Test
    void createsStreamWhenMissingWithFullStreamCustomizerSettings() throws Exception {
        Connection connection = mock(Connection.class);
        JetStreamManagement jsm = mock(JetStreamManagement.class);
        when(connection.jetStreamManagement()).thenReturn(jsm);

        JetStreamApiException notFound = mock(JetStreamApiException.class);
        when(notFound.getApiErrorCode()).thenReturn(10059);
        when(jsm.getStreamInfo("CVP_ORDERS")).thenThrow(notFound);

        CvpEventBusDurableStreamInitializer initializer = new CvpEventBusDurableStreamInitializer() {
            @Override
            public CvpBrokerType brokerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public String streamName() {
                return "CVP_ORDERS";
            }

            @Override
            public List<CvpEventBusSubject> subjects() {
                return List.of(CvpEventBusSubjects.from("cvp.orders.>"));
            }

            @Override
            public CvpEventBusStreamConfigCustomizer streamConfigCustomizer() {
                return CvpNatsStreamConfigCustomizer.builder()
                        .description("Primary orders stream")
                        .storageType(StorageType.Memory)
                        .retentionPolicy(RetentionPolicy.Limits)
                        .discardPolicy(DiscardPolicy.Old)
                        .maxAge(Duration.ofDays(7))
                        .maxBytes(1024L * 1024L * 64L)
                        .duplicateWindow(Duration.ofMinutes(2))
                        .replicas(1)
                        .compressionOption(CompressionOption.S2)
                        .allowDirect(true)
                        .metadata(Map.of("domain", "orders"))
                        .build();
            }
        };

        CvpNatsStreamInitializerManager manager = new CvpNatsStreamInitializerManager(connection, StorageType.File);
        manager.initializeStreams(List.of(initializer));

        ArgumentCaptor<StreamConfiguration> captor = ArgumentCaptor.forClass(StreamConfiguration.class);
        verify(jsm).addStream(captor.capture());

        StreamConfiguration created = captor.getValue();
        assertThat(created.getName()).isEqualTo("CVP_ORDERS");
        assertThat(created.getSubjects()).containsExactly("cvp.orders.>");
        assertThat(created.getDescription()).isEqualTo("Primary orders stream");
        assertThat(created.getStorageType()).isEqualTo(StorageType.Memory);
        assertThat(created.getRetentionPolicy()).isEqualTo(RetentionPolicy.Limits);
        assertThat(created.getDiscardPolicy()).isEqualTo(DiscardPolicy.Old);
        assertThat(created.getMaxAge()).isEqualTo(Duration.ofDays(7));
        assertThat(created.getMaxBytes()).isEqualTo(1024L * 1024L * 64L);
        assertThat(created.getDuplicateWindow()).isEqualTo(Duration.ofMinutes(2));
        assertThat(created.getReplicas()).isEqualTo(1);
        assertThat(created.getCompressionOption()).isEqualTo(CompressionOption.S2);
        assertThat(created.getAllowDirect()).isTrue();
        assertThat(created.getMetadata()).containsEntry("domain", "orders");
    }

    @Test
    void updatesExistingStreamPreservingSubjectsAndImmutableStorageType() throws Exception {
        Connection connection = mock(Connection.class);
        JetStreamManagement jsm = mock(JetStreamManagement.class);
        when(connection.jetStreamManagement()).thenReturn(jsm);

        StreamConfiguration existingConfig = StreamConfiguration.builder()
                .name("CVP_ORDERS")
                .subjects("cvp.orders.created")
                .storageType(StorageType.File)
                .build();
        StreamInfo existingInfo = mock(StreamInfo.class);
        when(existingInfo.getConfiguration()).thenReturn(existingConfig);
        when(jsm.getStreamInfo("CVP_ORDERS")).thenReturn(existingInfo);

        CvpEventBusDurableStreamInitializer initializer = new CvpEventBusDurableStreamInitializer() {
            @Override
            public CvpBrokerType brokerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public String streamName() {
                return "CVP_ORDERS";
            }

            @Override
            public List<CvpEventBusSubject> subjects() {
                return List.of(CvpEventBusSubjects.from("cvp.orders.cancelled"));
            }

            @Override
            public CvpEventBusStreamConfigCustomizer streamConfigCustomizer() {
                return CvpNatsStreamConfigCustomizer.builder()
                        .storageType(StorageType.Memory) // immutable — should be ignored safely on update
                        .maxAge(Duration.ofDays(14))
                        .build();
            }
        };

        CvpNatsStreamInitializerManager manager = new CvpNatsStreamInitializerManager(connection, StorageType.File);
        manager.initializeStreams(List.of(initializer));

        ArgumentCaptor<StreamConfiguration> captor = ArgumentCaptor.forClass(StreamConfiguration.class);
        verify(jsm).updateStream(captor.capture());

        StreamConfiguration updated = captor.getValue();
        assertThat(updated.getStorageType()).isEqualTo(StorageType.File);
        assertThat(updated.getMaxAge()).isEqualTo(Duration.ofDays(14));
        assertThat(updated.getSubjects()).containsExactlyInAnyOrder("cvp.orders.created", "cvp.orders.cancelled");
    }

    @Test
    void skipsUpdateWhenAutoUpdateIsFalseAndIgnoresNonNatsBrokers() throws Exception {
        Connection connection = mock(Connection.class);
        JetStreamManagement jsm = mock(JetStreamManagement.class);
        when(connection.jetStreamManagement()).thenReturn(jsm);

        StreamInfo existingInfo = mock(StreamInfo.class);
        when(jsm.getStreamInfo("CVP_AUDIT")).thenReturn(existingInfo);

        CvpEventBusDurableStreamInitializer noUpdateInit = new CvpEventBusDurableStreamInitializer() {
            @Override
            public CvpBrokerType brokerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public String streamName() {
                return "CVP_AUDIT";
            }

            @Override
            public List<CvpEventBusSubject> subjects() {
                return List.of(CvpEventBusSubjects.from("cvp.audit.>"));
            }

            @Override
            public boolean autoUpdate() {
                return false;
            }
        };

        CvpEventBusDurableStreamInitializer kafkaInit = new CvpEventBusDurableStreamInitializer() {
            @Override
            public CvpBrokerType brokerType() {
                return CvpBrokerType.KAFKA;
            }

            @Override
            public String streamName() {
                return "kafka-topic";
            }

            @Override
            public List<CvpEventBusSubject> subjects() {
                return List.of(CvpEventBusSubjects.from("cvp.kafka.orders"));
            }
        };

        CvpNatsStreamInitializerManager manager = new CvpNatsStreamInitializerManager(connection, StorageType.File);
        manager.initializeStreams(List.of(noUpdateInit, kafkaInit));

        verify(jsm, never()).updateStream(any());
        verify(jsm, never()).addStream(any());
    }

    @Test
    void lifecycleExecutesStreamInitializerManagersBeforeConsumerManagers() {
        List<String> order = new ArrayList<>();

        CvpEventBusDurableStreamInitializer streamInit = new CvpEventBusDurableStreamInitializer() {
            @Override
            public CvpBrokerType brokerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public String streamName() {
                return "CVP_ORDERS";
            }

            @Override
            public List<CvpEventBusSubject> subjects() {
                return List.of(CvpEventBusSubjects.from("cvp.orders.>"));
            }
        };

        CvpEventBusStreamInitializerManager initManager = new CvpEventBusStreamInitializerManager() {
            @Override
            public CvpBrokerType brokerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public void initializeStreams(List<CvpEventBusDurableStreamInitializer> initializers) {
                order.add("PHASE_1_STREAMS");
            }
        };

        CvpEventHandler handler = new CvpEventHandler() {
            @Override
            public CvpBrokerType handlerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public CvpEventBusSubject subject() {
                return CvpEventBusSubjects.from("cvp.orders.created");
            }

            @Override
            public List<CloudEvent> handle(List<CloudEvent> events) {
                return null;
            }
        };

        EventConsumerManager consumerManager = new EventConsumerManager() {
            private boolean running;

            @Override
            public CvpBrokerType brokerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public boolean supportsDurable() {
                return true;
            }

            @Override
            public void start(List<CvpEventHandler> handlers) {
                order.add("PHASE_2_CONSUMERS");
                running = true;
            }

            @Override
            public void stop(Duration drainTimeout) {
                running = false;
            }

            @Override
            public boolean isRunning() {
                return running;
            }
        };

        CvpEventBusV2Lifecycle lifecycle = new CvpEventBusV2Lifecycle(
                List.of(streamInit),
                List.of(initManager),
                List.of(handler),
                List.of(consumerManager),
                Duration.ofSeconds(5)
        );

        lifecycle.start();
        assertThat(order).containsExactly("PHASE_1_STREAMS", "PHASE_2_CONSUMERS");
        lifecycle.stop();
    }

    @Test
    void validatorRejectsInvalidStreamInitializerMetadata() {
        CvpEventBusDurableStreamInitializer blankStream = new CvpEventBusDurableStreamInitializer() {
            @Override
            public CvpBrokerType brokerType() {
                return CvpBrokerType.NATS;
            }

            @Override
            public String streamName() {
                return "   ";
            }

            @Override
            public List<CvpEventBusSubject> subjects() {
                return List.of(CvpEventBusSubjects.from("cvp.orders.>"));
            }
        };

        assertThatThrownBy(() -> HandlerContractValidator.validateStreamInitializer(blankStream))
                .isInstanceOf(CvpInvalidEventHandlerException.class)
                .hasMessageContaining("streamName");
    }
}
