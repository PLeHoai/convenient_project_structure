package com.convpack.eventbus.v2.api;

import io.cloudevents.CloudEvent;

import java.time.Duration;
import java.util.List;

/**
 * Declarative event consumer contract for {@code cvp-eventbus-v2}.
 *
 * <p>Consuming Spring Boot applications expose beans implementing this interface, configure
 * only the consumer behavior they need by overriding the default methods, and implement
 * business logic in either {@link #handle(List)} (when {@link #useCloudEvent()} is {@code true})
 * or {@link #handleRaw(List)} (when {@link #useCloudEvent()} is {@code false}).
 *
 * <p><strong>Startup Validation Contract:</strong>
 * <ul>
 *   <li>If {@link #useCloudEvent()} returns {@code true} (default), the implementing class
 *       <strong>must</strong> override {@link #handle(List)}.</li>
 *   <li>If {@link #useCloudEvent()} returns {@code false}, the implementing class
 *       <strong>must</strong> override {@link #handleRaw(List)}.</li>
 *   <li>Failing to override the matching method causes immediate fail-fast startup rejection
 *       via {@link com.convpack.eventbus.v2.api.exception.CvpInvalidEventHandlerException}.</li>
 * </ul>
 *
 * <p><strong>User-Finalized Ack / Nak Semantics (Durable Consumers):</strong>
 * The return value of {@link #handle(List)} or {@link #handleRaw(List)} determines exactly
 * which messages are acknowledged versus redelivered:
 * <ul>
 *   <li>Returning {@code null} acknowledges <strong>all</strong> messages in the delivered batch.</li>
 *   <li>Returning an empty list ({@code List.of()}) negatively acknowledges ({@code nak})
 *       <strong>all</strong> messages in the batch — ideal for strict-order consumers that require
 *       whole-batch redelivery when any item fails.</li>
 *   <li>Returning a non-empty subset acknowledges <strong>only</strong> the returned messages
 *       (matched by CloudEvent {@code id} or {@link RawEvent#eventId()}) and {@code nak}s all
 *       remaining messages in the batch for partial redelivery.</li>
 * </ul>
 *
 * <p><strong>Max Redeliveries &amp; DLQ:</strong>
 * Each {@code nak} follows the broker's registered redelivery convention up to {@link #maxDeliver()}
 * (default {@code 3}). Once a message has been delivered {@link #maxDeliver()} times and is still
 * not acknowledged, the consumer manager routes it to the Dead-Letter Queue
 * ({@code <subject>.dlq}) and terminates further broker redeliveries.
 */
public interface CvpEventHandler {

    /** Default maximum delivery attempts before a persistently failing message is routed to the DLQ. */
    int DEFAULT_MAX_DELIVER = 3;

    /** Default TTL for entries recorded in the idempotency store. */
    Duration DEFAULT_IDEMPOTENCY_TTL = Duration.ofHours(24);

    /**
     * Returns the target message broker type (e.g. {@link CvpBrokerType#NATS}).
     * Only consumer managers matching this exact {@link CvpBrokerType} will bind this handler.
     *
     * @return non-null broker type
     */
    CvpBrokerType handlerType();

    /**
     * Returns the logical {@link CvpEventBusSubject} subscribed by this handler.
     *
     * <p>Instances must be built via {@link CvpEventBusSubjects}. When
     * {@link #numberOfPartitions()} is greater than {@code 1}, consumers are automatically
     * created for {@code <subject>.partition.0} through {@code <subject>.partition.<N-1>}.
     *
     * @return non-null validated subject
     */
    CvpEventBusSubject subject();

    /**
     * Returns whether this consumer uses durable, at-least-once delivery semantics
     * (e.g. NATS JetStream Pull consumer) versus fire-and-forget at-most-once delivery
     * (e.g. Core NATS subscription).
     *
     * @return {@code false} by default (fire-and-forget); override to {@code true} for durable consumption
     */
    default boolean isDurable() {
        return false;
    }

    /**
     * Returns whether incoming broker messages are decoded into CloudEvents v1.0
     * ({@link #handle(List)}) or delivered as raw bytes ({@link #handleRaw(List)}).
     *
     * @return {@code true} by default (CloudEvents v1.0); override to {@code false} for raw bytes
     */
    default boolean useCloudEvent() {
        return true;
    }

    /**
     * Returns the number of concurrent consumer worker instances spawned for this handler
     * (per partition when {@link #numberOfPartitions()} &gt; 1).
     *
     * <p>For durable NATS consumers, all instances share the same durable consumer group and
     * pull batches concurrently on Java 21 Virtual Threads. For non-durable NATS Core consumers
     * with {@code numberOfInstances() > 1}, instances automatically join a shared load-balancing
     * queue group.
     *
     * @return positive worker count (default {@code 1})
     */
    default int numberOfInstances() {
        return 1;
    }

    /**
     * Returns the maximum number of messages fetched per batch cycle before invoking
     * {@link #handle(List)} or {@link #handleRaw(List)}.
     *
     * @return positive batch size (default {@code 1})
     */
    default int batchSize() {
        return 1;
    }

    /**
     * Returns the optional pacing delay applied between fetch/processing cycles.
     *
     * @return non-negative duration (default {@link Duration#ZERO})
     */
    default Duration consumeDelay() {
        return Duration.ZERO;
    }

    /**
     * Returns the number of logical subject partitions for this consumer.
     *
     * <p><strong>Automatic Subject Partitioning Convention:</strong>
     * <ul>
     *   <li>When {@code numberOfPartitions() == 1} (default), the consumer subscribes directly
     *       to {@link #subject()} without any partition suffix.</li>
     *   <li>When {@code numberOfPartitions() > 1}, the consumer manager automatically creates
     *       dedicated consumers for each partition {@code index} in {@code [0, numberOfPartitions - 1]}
     *       using the suffixed subject {@code "<original_subject>.partition.<index_of_partition>"}
     *       (for example, {@code "cvp.orders.created.partition.0"},
     *       {@code "cvp.orders.created.partition.1"}, etc.).</li>
     * </ul>
     *
     * @return positive partition count (default {@code 1})
     */
    default int numberOfPartitions() {
        return 1;
    }

    /**
     * Returns the maximum number of times the broker may deliver a message to this handler
     * before the durable consumer manager routes it to the Dead-Letter Queue ({@code <subject>.dlq})
     * and terminates redelivery.
     *
     * <p>Registered directly with the broker consumer configuration (e.g. JetStream
     * {@code maxDeliver}). Defaults to {@value #DEFAULT_MAX_DELIVER}.
     *
     * @return positive max delivery count (default {@code 3})
     */
    default int maxDeliver() {
        return DEFAULT_MAX_DELIVER;
    }

    /**
     * Returns whether automatic two-phase idempotency deduplication is enabled for this consumer.
     *
     * <p>When {@code true}:
     * <ol>
     *   <li>Before invoking the handler, the manager reads the event key from
     *       {@link com.convpack.eventbus.v2.idempotency.CvpEventBusIdempotencyStore}.</li>
     *   <li>If the value is {@code "1"} (already processed), the event is skipped and immediately ACKed.</li>
     *   <li>If the value is absent or {@code "0"} (in-progress / previous unfinished attempt), the manager
     *       marks the key as {@code "0"} and passes the event to the handler.</li>
     *   <li>Only events acknowledged by the handler's return value are promoted to {@code "1"} before
     *       sending the broker ACK; failed/NAKed events remain {@code "0"} for clean retry.</li>
     * </ol>
     *
     * @return {@code false} by default; override to {@code true} to enable idempotency protection
     */
    default boolean useIdempotencyStore() {
        return false;
    }

    /**
     * Returns the retention TTL applied when writing entries to the idempotency store.
     *
     * @return positive TTL duration (default 24 hours)
     */
    default Duration idempotencyTtl() {
        return DEFAULT_IDEMPOTENCY_TTL;
    }

    /**
     * Optional broker-typed configuration customizer (for example,
     * {@code CvpNatsHandlerConfigCustomizer.builder()...build()} for {@link CvpBrokerType#NATS}).
     *
     * <p>During startup, {@code HandlerContractValidator} verifies that the returned customizer's
     * {@link CvpEventBusHandlerConfigCustomizer#brokerType()} matches {@link #handlerType()}
     * and invokes {@link CvpEventBusHandlerConfigCustomizer#validate()}. The matching
     * {@link EventConsumerManager} then applies all non-null overrides on top of
     * {@code cvp-eventbus-v2} defaults while preserving library safety invariants.
     *
     * @return optional broker-typed customizer, or {@code null} to use convention defaults
     */
    default CvpEventBusHandlerConfigCustomizer configCustomizer() {
        return null;
    }

    /**
     * Reserved extension hook for broker-specific curated capability configurations.
     *
     * <p>In {@code cvp-eventbus-v2} v1, consumer managers ignore this value and rely on
     * {@link #configCustomizer()}, convention-based defaults, and {@code application.yaml}
     * properties. Future versions may interpret curated broker-specific extra config objects.
     *
     * @return optional broker-specific extra configuration object, or {@code null} (default)
     */
    default Object extraConfig() {
        return null;
    }

    /**
     * Processes a batch of decoded CloudEvents v1.0 messages when {@link #useCloudEvent()} is {@code true}.
     *
     * <p><strong>Return value contract:</strong>
     * <ul>
     *   <li>Return {@code null} to ACK every event in {@code events}.</li>
     *   <li>Return {@code List.of()} to NAK every event in {@code events} (strict-order whole-batch retry).</li>
     *   <li>Return a subset of {@code events} to ACK only those events and NAK all omitted events.</li>
     * </ul>
     *
     * @param events non-empty immutable batch of incoming {@link CloudEvent}s
     * @return list of successfully processed events to ACK, or {@code null} to ACK all
     */
    default List<CloudEvent> handle(List<CloudEvent> events) {
        throw new UnsupportedOperationException(
                getClass().getName() + " declared useCloudEvent()=true but did not override handle(List<CloudEvent>)");
    }

    /**
     * Processes a batch of raw binary messages when {@link #useCloudEvent()} is {@code false}.
     *
     * <p><strong>Return value contract:</strong>
     * <ul>
     *   <li>Return {@code null} to ACK every event in {@code events}.</li>
     *   <li>Return {@code List.of()} to NAK every event in {@code events} (strict-order whole-batch retry).</li>
     *   <li>Return a subset of {@code events} to ACK only those events and NAK all omitted events.</li>
     * </ul>
     *
     * @param events non-empty immutable batch of incoming {@link RawEvent}s
     * @return list of successfully processed raw events to ACK, or {@code null} to ACK all
     */
    default List<RawEvent> handleRaw(List<RawEvent> events) {
        throw new UnsupportedOperationException(
                getClass().getName() + " declared useCloudEvent()=false but did not override handleRaw(List<RawEvent>)");
    }
}
