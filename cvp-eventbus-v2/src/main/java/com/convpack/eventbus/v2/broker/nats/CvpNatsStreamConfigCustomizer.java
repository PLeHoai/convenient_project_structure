package com.convpack.eventbus.v2.broker.nats;

import com.convpack.eventbus.v2.api.CvpBrokerType;
import com.convpack.eventbus.v2.api.CvpEventBusStreamConfigCustomizer;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import io.nats.client.api.CompressionOption;
import io.nats.client.api.ConsumerLimits;
import io.nats.client.api.DiscardPolicy;
import io.nats.client.api.Mirror;
import io.nats.client.api.Placement;
import io.nats.client.api.Republish;
import io.nats.client.api.RetentionPolicy;
import io.nats.client.api.Source;
import io.nats.client.api.StorageType;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.api.SubjectTransform;
import lombok.Builder;
import lombok.Getter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Lombok {@code @Builder}-powered NATS JetStream stream configuration customizer implementing
 * {@link CvpEventBusStreamConfigCustomizer}.
 *
 * <p>Wraps all configuration properties supported by official {@code io.nats:jnats}
 * {@link StreamConfiguration.Builder} so developers declaring a
 * {@link com.convpack.eventbus.v2.api.CvpEventBusDurableStreamInitializer} can specify
 * retention, limits, replication, storage, compression, mirrors/sources, republish rules,
 * subject transforms, and metadata declaratively without writing {@code JetStreamManagement}
 * boilerplate.
 *
 * <p>Example:
 * <pre>{@code
 * @Override
 * public CvpEventBusStreamConfigCustomizer streamConfigCustomizer() {
 *     return CvpNatsStreamConfigCustomizer.builder()
 *             .description("Durable order lifecycle events")
 *             .storageType(StorageType.File)
 *             .retentionPolicy(RetentionPolicy.Limits)
 *             .discardPolicy(DiscardPolicy.Old)
 *             .maxAge(Duration.ofDays(7))
 *             .maxBytes(5L * 1024 * 1024 * 1024)
 *             .duplicateWindow(Duration.ofMinutes(2))
 *             .replicas(3)
 *             .compressionOption(CompressionOption.S2)
 *             .allowDirect(true)
 *             .build();
 * }
 * }</pre>
 */
@Getter
@Builder(toBuilder = true)
public final class CvpNatsStreamConfigCustomizer implements CvpEventBusStreamConfigCustomizer {

    private static final Logger log = LoggerFactory.getLogger(CvpNatsStreamConfigCustomizer.class);

    /** Human-readable stream description stored on the NATS server. */
    private final String description;

    /** Storage backend ({@link StorageType#File} or {@link StorageType#Memory}). Immutable after creation. */
    private final StorageType storageType;

    /** Stream retention policy ({@link RetentionPolicy#Limits}, {@link RetentionPolicy#Interest}, {@link RetentionPolicy#WorkQueue}). */
    private final RetentionPolicy retentionPolicy;

    /** Discard policy when limits are reached ({@link DiscardPolicy#Old} or {@link DiscardPolicy#New}). */
    private final DiscardPolicy discardPolicy;

    /** Applies {@link DiscardPolicy#New} strictly per subject when combined with {@link #maxMessagesPerSubject}. */
    private final Boolean discardNewPerSubject;

    /** Maximum total messages stored in the stream ({@code -1} for unlimited). */
    private final Long maxMessages;

    /** Maximum messages retained per individual subject ({@code -1} for unlimited). */
    private final Long maxMessagesPerSubject;

    /** Maximum total bytes stored in the stream ({@code -1} for unlimited). */
    private final Long maxBytes;

    /** Maximum size in bytes of any single published message ({@code -1} for unlimited). */
    private final Integer maximumMessageSize;

    /** Maximum age of messages retained in the stream. */
    private final Duration maxAge;

    /** Maximum number of consumers allowed on the stream ({@code -1} for unlimited). */
    private final Long maxConsumers;

    /** Deduplication window for {@code Nats-Msg-Id} duplicate detection. */
    private final Duration duplicateWindow;

    /** Number of Raft replicas for this stream (1, 3, or 5 in clustered NATS). */
    private final Integer replicas;

    /** Disables publish acknowledgments on the stream when {@code true} (not recommended for durable guarantees). */
    private final Boolean noAck;

    /** Cluster/tag placement directive for stream replicas. */
    private final Placement placement;

    /** Mirror configuration if this stream mirrors another JetStream stream. */
    private final Mirror mirror;

    /** Source stream configurations aggregated into this stream. */
    private final List<Source> sources;

    /** Seals the stream against further publishes/mutations when {@code true}. */
    private final Boolean sealed;

    /** Prohibits individual message deletion via the JetStream API when {@code true}. */
    private final Boolean denyDelete;

    /** Prohibits stream purge via the JetStream API when {@code true}. */
    private final Boolean denyPurge;

    /** Enables {@code Nats-Rollup} header support on this stream. */
    private final Boolean allowRollup;

    /** Enables direct high-speed message get API on this stream. */
    private final Boolean allowDirect;

    /** Enables unified direct access for stream mirrors. */
    private final Boolean mirrorDirect;

    /** Server-side storage compression ({@link CompressionOption#None} or {@link CompressionOption#S2}). */
    private final CompressionOption compressionOption;

    /** Initial starting sequence number for a newly created stream (must be &gt;= 1). */
    private final Long firstSequence;

    /** TTL for server-emitted subject delete/purge markers (NATS 2.10+). */
    private final Duration subjectDeleteMarkerTtl;

    /** Automatic republish rule executed after messages are persisted in the stream. */
    private final Republish republish;

    /** Subject transformation rule applied before messages are persisted. */
    private final SubjectTransform subjectTransform;

    /** Stream-wide defaults/limits enforced on attached consumers. */
    private final ConsumerLimits consumerLimits;

    /** Arbitrary server-side metadata key-value pairs attached to the stream. */
    private final Map<String, String> metadata;

    /** Optional additional typed {@link CvpEventBusSubject}s appended to the initializer's subject list. */
    private final List<CvpEventBusSubject> extraSubjects;

    /** Optional low-level escape hatch invoked after all builder properties are applied. */
    private final Consumer<StreamConfiguration.Builder> nativeStreamCustomizer;

    @Override
    public CvpBrokerType brokerType() {
        return CvpBrokerType.NATS;
    }

    @Override
    public void validate() {
        if (replicas != null && (replicas < 1 || replicas > 5)) {
            throw new IllegalArgumentException("replicas must be between 1 and 5, got " + replicas);
        }
        if (maxAge != null && maxAge.isNegative()) {
            throw new IllegalArgumentException("maxAge must not be negative, got " + maxAge);
        }
        if (duplicateWindow != null && duplicateWindow.isNegative()) {
            throw new IllegalArgumentException("duplicateWindow must not be negative, got " + duplicateWindow);
        }
        if (subjectDeleteMarkerTtl != null && subjectDeleteMarkerTtl.isNegative()) {
            throw new IllegalArgumentException(
                    "subjectDeleteMarkerTtl must not be negative, got " + subjectDeleteMarkerTtl);
        }
        if (firstSequence != null && firstSequence < 1L) {
            throw new IllegalArgumentException("firstSequence must be >= 1, got " + firstSequence);
        }
        if (extraSubjects != null) {
            for (CvpEventBusSubject subject : extraSubjects) {
                if (subject == null) {
                    throw new IllegalArgumentException("extraSubjects must not contain null entries");
                }
                NatsSubjectMapper.toSubscribeSubject(subject);
            }
        }
    }

    /**
     * Resolves extra subjects mapped to NATS subject strings.
     */
    public Set<String> resolveExtraNatsSubjects() {
        if (extraSubjects == null || extraSubjects.isEmpty()) {
            return Set.of();
        }
        Set<String> resolved = new LinkedHashSet<>();
        for (CvpEventBusSubject subject : extraSubjects) {
            resolved.add(NatsSubjectMapper.toSubscribeSubject(subject));
        }
        return resolved;
    }

    /**
     * Builds a brand-new {@link StreamConfiguration} for {@code JetStreamManagement#addStream}.
     */
    public StreamConfiguration toStreamConfiguration(
            String streamName,
            Collection<String> subjects,
            StorageType defaultStorageType
    ) {
        Objects.requireNonNull(streamName, "streamName must not be null");
        Objects.requireNonNull(subjects, "subjects must not be null");
        Objects.requireNonNull(defaultStorageType, "defaultStorageType must not be null");
        validate();

        StreamConfiguration.Builder builder = StreamConfiguration.builder()
                .name(streamName.trim())
                .subjects(new LinkedHashSet<>(subjects))
                .storageType(storageType != null ? storageType : defaultStorageType);

        applyMutableAndCreationFields(builder, true);
        return builder.build();
    }

    /**
     * Builds an updated {@link StreamConfiguration} for {@code JetStreamManagement#updateStream},
     * starting from {@code existing} so broker-immutable fields (such as {@link StorageType}
     * and {@code firstSequence}) are safely preserved.
     */
    public StreamConfiguration toUpdatedStreamConfiguration(
            StreamConfiguration existing,
            Collection<String> mergedSubjects
    ) {
        Objects.requireNonNull(existing, "existing must not be null");
        Objects.requireNonNull(mergedSubjects, "mergedSubjects must not be null");
        validate();

        if (storageType != null && existing.getStorageType() != null && storageType != existing.getStorageType()) {
            log.warn("JetStream stream '{}' already exists with StorageType.{}; ignoring immutable change to StorageType.{}",
                    existing.getName(), existing.getStorageType(), storageType);
        }

        StreamConfiguration.Builder builder = StreamConfiguration.builder(existing)
                .subjects(new LinkedHashSet<>(mergedSubjects));

        applyMutableAndCreationFields(builder, false);
        return builder.build();
    }

    private void applyMutableAndCreationFields(StreamConfiguration.Builder builder, boolean isCreate) {
        if (description != null) {
            builder.description(description);
        }
        if (retentionPolicy != null && isCreate) {
            // RetentionPolicy is immutable on existing JetStream streams
            builder.retentionPolicy(retentionPolicy);
        }
        if (discardPolicy != null) {
            builder.discardPolicy(discardPolicy);
        }
        if (discardNewPerSubject != null) {
            builder.discardNewPerSubject(discardNewPerSubject);
        }
        if (maxMessages != null) {
            builder.maxMessages(maxMessages);
        }
        if (maxMessagesPerSubject != null) {
            builder.maxMessagesPerSubject(maxMessagesPerSubject);
        }
        if (maxBytes != null) {
            builder.maxBytes(maxBytes);
        }
        if (maximumMessageSize != null) {
            builder.maximumMessageSize(maximumMessageSize);
        }
        if (maxAge != null) {
            builder.maxAge(maxAge);
        }
        if (maxConsumers != null) {
            builder.maxConsumers(maxConsumers);
        }
        if (duplicateWindow != null) {
            builder.duplicateWindow(duplicateWindow);
        }
        if (replicas != null) {
            builder.replicas(replicas);
        }
        if (noAck != null) {
            builder.noAck(noAck);
        }
        if (placement != null) {
            builder.placement(placement);
        }
        if (mirror != null) {
            builder.mirror(mirror);
        }
        if (sources != null) {
            builder.sources(List.copyOf(sources));
        }
        if (Boolean.TRUE.equals(sealed)) {
            builder.seal();
        }
        if (denyDelete != null) {
            builder.denyDelete(denyDelete);
        }
        if (denyPurge != null) {
            builder.denyPurge(denyPurge);
        }
        if (allowRollup != null) {
            builder.allowRollup(allowRollup);
        }
        if (allowDirect != null) {
            builder.allowDirect(allowDirect);
        }
        if (mirrorDirect != null) {
            builder.mirrorDirect(mirrorDirect);
        }
        if (compressionOption != null) {
            builder.compressionOption(compressionOption);
        }
        if (firstSequence != null && isCreate) {
            builder.firstSequence(firstSequence);
        }
        if (subjectDeleteMarkerTtl != null) {
            builder.subjectDeleteMarkerTtl(subjectDeleteMarkerTtl);
        }
        if (republish != null) {
            builder.republish(republish);
        }
        if (subjectTransform != null) {
            builder.subjectTransform(subjectTransform);
        }
        if (consumerLimits != null) {
            builder.consumerLimits(consumerLimits);
        }
        if (metadata != null && !metadata.isEmpty()) {
            builder.metadata(Map.copyOf(metadata));
        }
        if (nativeStreamCustomizer != null) {
            nativeStreamCustomizer.accept(builder);
        }
    }
}
