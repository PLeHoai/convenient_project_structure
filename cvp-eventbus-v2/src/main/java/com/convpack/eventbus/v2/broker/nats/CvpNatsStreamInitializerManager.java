package com.convpack.eventbus.v2.broker.nats;

import com.convpack.eventbus.v2.api.CvpBrokerType;
import com.convpack.eventbus.v2.api.CvpEventBusDurableStreamInitializer;
import com.convpack.eventbus.v2.api.CvpEventBusStreamConfigCustomizer;
import com.convpack.eventbus.v2.api.CvpEventBusStreamInitializerManager;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.exception.CvpEventBusException;
import com.convpack.eventbus.v2.api.exception.CvpInvalidEventHandlerException;
import io.nats.client.Connection;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamManagement;
import io.nats.client.api.StorageType;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.api.StreamInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

/**
 * NATS JetStream implementation of {@link CvpEventBusStreamInitializerManager}.
 *
 * <p>Automatically discovers and executes all {@link CvpEventBusDurableStreamInitializer}
 * beans where {@code brokerType() == CvpBrokerType.NATS}, hiding all
 * {@link JetStreamManagement} create/update/subject-merge boilerplate from microservice code.
 *
 * <p>Executed during Phase 1 of {@code CvpEventBusV2Lifecycle} startup — strictly prior to
 * starting {@link NatsDurableEventConsumerManager} — so developer-declared stream policies
 * (storage type, retention, maxAge, replicas, compression, mirrors/sources) are created first.
 * Thread-safe via {@link ReentrantLock} (Virtual Thread friendly).
 */
public final class CvpNatsStreamInitializerManager implements CvpEventBusStreamInitializerManager {

    private static final Logger log = LoggerFactory.getLogger(CvpNatsStreamInitializerManager.class);
    private static final int STREAM_NOT_FOUND_ERR_CODE = 10059;

    private final Connection connection;
    private final StorageType defaultStorageType;
    private final ReentrantLock lock = new ReentrantLock();

    public CvpNatsStreamInitializerManager(Connection connection, StorageType defaultStorageType) {
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.defaultStorageType = Objects.requireNonNull(defaultStorageType, "defaultStorageType must not be null");
    }

    @Override
    public CvpBrokerType brokerType() {
        return CvpBrokerType.NATS;
    }

    @Override
    public void initializeStreams(List<CvpEventBusDurableStreamInitializer> initializers) {
        Objects.requireNonNull(initializers, "initializers must not be null");
        List<CvpEventBusDurableStreamInitializer> matching = initializers.stream()
                .filter(init -> init.brokerType() == CvpBrokerType.NATS)
                .toList();

        if (matching.isEmpty()) {
            log.debug("No NATS durable stream initializers discovered; relying on consumer auto-provisioning");
            return;
        }

        lock.lock();
        try {
            JetStreamManagement jsm = connection.jetStreamManagement();
            for (CvpEventBusDurableStreamInitializer initializer : matching) {
                initializeSingleStream(jsm, initializer);
            }
            log.info("Initialized {} NATS JetStream durable stream(s) via CvpNatsStreamInitializerManager",
                    matching.size());
        } catch (IOException ex) {
            throw new CvpEventBusException("Failed to obtain JetStreamManagement for stream initialization", ex);
        } finally {
            lock.unlock();
        }
    }

    private void initializeSingleStream(JetStreamManagement jsm, CvpEventBusDurableStreamInitializer initializer) {
        String streamName = validateAndTrimStreamName(initializer);
        CvpNatsStreamConfigCustomizer customizer = resolveNatsCustomizer(initializer, streamName);
        Set<String> declaredSubjects = resolveDeclaredSubjects(initializer, customizer, streamName);

        try {
            StreamInfo existing = jsm.getStreamInfo(streamName);
            if (!initializer.autoUpdate()) {
                log.info("JetStream stream '{}' already exists and autoUpdate=false; skipping update", streamName);
                return;
            }

            Set<String> mergedSubjects = new LinkedHashSet<>(existing.getConfiguration().getSubjects());
            mergedSubjects.addAll(declaredSubjects);

            StreamConfiguration updated = customizer != null
                    ? customizer.toUpdatedStreamConfiguration(existing.getConfiguration(), mergedSubjects)
                    : StreamConfiguration.builder(existing.getConfiguration())
                            .subjects(mergedSubjects)
                            .build();

            jsm.updateStream(updated);
            log.info("Updated JetStream stream '{}' via initializer {} with subjects {}",
                    streamName, initializer.getClass().getSimpleName(), mergedSubjects);
        } catch (JetStreamApiException ex) {
            if (ex.getApiErrorCode() != STREAM_NOT_FOUND_ERR_CODE) {
                throw new CvpEventBusException(
                        "Failed to inspect or update JetStream stream '" + streamName + "'", ex);
            }
            StreamConfiguration created = customizer != null
                    ? customizer.toStreamConfiguration(streamName, declaredSubjects, defaultStorageType)
                    : StreamConfiguration.builder()
                            .name(streamName)
                            .subjects(declaredSubjects)
                            .storageType(defaultStorageType)
                            .build();
            try {
                jsm.addStream(created);
                log.info("Created JetStream stream '{}' via initializer {} (storage={}, subjects={})",
                        streamName, initializer.getClass().getSimpleName(),
                        created.getStorageType(), declaredSubjects);
            } catch (IOException | JetStreamApiException createEx) {
                throw new CvpEventBusException(
                        "Failed to create JetStream stream '" + streamName + "'", createEx);
            }
        } catch (IOException ex) {
            throw new CvpEventBusException("I/O error initializing JetStream stream '" + streamName + "'", ex);
        }
    }

    static String validateAndTrimStreamName(CvpEventBusDurableStreamInitializer initializer) {
        String streamName = initializer.streamName();
        if (streamName == null || streamName.isBlank()) {
            throw new CvpInvalidEventHandlerException(
                    "Stream initializer " + initializer.getClass().getName()
                            + " must return a non-blank streamName()");
        }
        return streamName.trim();
    }

    static CvpNatsStreamConfigCustomizer resolveNatsCustomizer(
            CvpEventBusDurableStreamInitializer initializer,
            String streamName
    ) {
        CvpEventBusStreamConfigCustomizer raw = initializer.streamConfigCustomizer();
        if (raw == null) {
            return null;
        }
        if (raw.brokerType() != CvpBrokerType.NATS) {
            throw new CvpInvalidEventHandlerException(
                    "Stream initializer '" + streamName + "' declared brokerType=NATS but returned customizer for "
                            + raw.brokerType());
        }
        if (!(raw instanceof CvpNatsStreamConfigCustomizer natsCustomizer)) {
            throw new CvpInvalidEventHandlerException(
                    "Stream initializer '" + streamName
                            + "' must return CvpNatsStreamConfigCustomizer for brokerType=NATS, got "
                            + raw.getClass().getName());
        }
        natsCustomizer.validate();
        return natsCustomizer;
    }

    static Set<String> resolveDeclaredSubjects(
            CvpEventBusDurableStreamInitializer initializer,
            CvpNatsStreamConfigCustomizer customizer,
            String streamName
    ) {
        List<CvpEventBusSubject> subjects = initializer.subjects();
        if (subjects == null || subjects.isEmpty()) {
            throw new CvpInvalidEventHandlerException(
                    "Stream initializer '" + streamName + "' must declare at least one CvpEventBusSubject");
        }
        Set<String> resolved = new LinkedHashSet<>();
        for (CvpEventBusSubject subject : subjects) {
            if (subject == null) {
                throw new CvpInvalidEventHandlerException(
                        "Stream initializer '" + streamName + "' contains a null CvpEventBusSubject");
            }
            resolved.add(NatsSubjectMapper.toSubscribeSubject(subject));
        }
        if (customizer != null) {
            resolved.addAll(customizer.resolveExtraNatsSubjects());
        }
        return resolved;
    }
}
