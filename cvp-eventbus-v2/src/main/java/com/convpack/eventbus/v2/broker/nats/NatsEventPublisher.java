package com.convpack.eventbus.v2.broker.nats;

import com.convpack.eventbus.v2.api.CvpCloudEventFactory;
import com.convpack.eventbus.v2.api.CvpContentMode;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventPublisher;
import com.convpack.eventbus.v2.api.PublishResult;
import com.convpack.eventbus.v2.api.RawEvent;
import com.convpack.eventbus.v2.api.exception.CvpEventBusException;
import com.convpack.eventbus.v2.observability.EventMdcContext;
import io.cloudevents.CloudEvent;
import io.nats.client.Connection;
import io.nats.client.JetStream;
import io.nats.client.JetStreamApiException;
import io.nats.client.api.PublishAck;
import io.nats.client.impl.NatsMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * NATS-backed {@link CvpEventPublisher} supporting Core NATS (fire-and-forget) and
 * NATS JetStream (durable, broker-confirmed {@link PublishAck}) for both CloudEvents v1.0
 * and {@link RawEvent} binary payloads. Thread-safe.
 */
public final class NatsEventPublisher implements CvpEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(NatsEventPublisher.class);

    private final Connection connection;
    private final JetStream jetStream;
    private final NatsCloudEventCodec codec;
    private final CvpCloudEventFactory eventFactory;
    private final CvpContentMode defaultCvpContentMode;

    public NatsEventPublisher(
            Connection connection,
            NatsCloudEventCodec codec,
            CvpCloudEventFactory eventFactory,
            CvpContentMode defaultCvpContentMode
    ) {
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.codec = Objects.requireNonNull(codec, "codec must not be null");
        this.eventFactory = Objects.requireNonNull(eventFactory, "eventFactory must not be null");
        this.defaultCvpContentMode = Objects.requireNonNull(defaultCvpContentMode, "defaultContentMode must not be null");
        try {
            this.jetStream = connection.jetStream();
        } catch (IOException ex) {
            throw new CvpEventBusException("Failed to initialize NATS JetStream context", ex);
        }
    }

    @Override
    public PublishResult publish(CvpEventBusSubject subject, CloudEvent event) {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(event, "event must not be null");
        String natsSubject = NatsSubjectMapper.toPublishSubject(subject);

        try (EventMdcContext.Scope ignored = EventMdcContext.open(event)) {
            NatsMessage message = codec.encode(natsSubject, event, defaultCvpContentMode);
            connection.publish(message);
            log.debug("Published fire-and-forget CloudEvent id={} type={} to NATS subject '{}'",
                    event.getId(), event.getType(), natsSubject);
            return PublishResult.fireAndForget(event.getId(), natsSubject);
        }
    }

    @Override
    public PublishResult publish(CvpEventBusSubject subject, String eventType, Object payload) {
        return publish(subject, eventFactory.create(eventType, payload));
    }

    @Override
    public PublishResult publishDurable(CvpEventBusSubject subject, CloudEvent event) {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(event, "event must not be null");
        String natsSubject = NatsSubjectMapper.toPublishSubject(subject);

        try (EventMdcContext.Scope ignored = EventMdcContext.open(event)) {
            NatsMessage message = codec.encode(natsSubject, event, defaultCvpContentMode);
            PublishAck ack = jetStream.publish(message);
            log.debug("Published durable CloudEvent id={} type={} to NATS subject '{}' (stream={}, seq={})",
                    event.getId(), event.getType(), natsSubject, ack.getStream(), ack.getSeqno());
            return PublishResult.durableConfirmed(event.getId(), natsSubject, ack.getStream(), ack.getSeqno());
        } catch (IOException | JetStreamApiException ex) {
            throw new CvpEventBusException(
                    "Failed to durably publish CloudEvent id=" + event.getId()
                            + " to NATS JetStream subject '" + natsSubject + "'", ex);
        }
    }

    @Override
    public PublishResult publishDurable(CvpEventBusSubject subject, String eventType, Object payload) {
        return publishDurable(subject, eventFactory.create(eventType, payload));
    }

    @Override
    public CompletableFuture<PublishResult> publishAsync(CvpEventBusSubject subject, CloudEvent event) {
        return CompletableFuture.supplyAsync(() -> publish(subject, event));
    }

    @Override
    public CompletableFuture<PublishResult> publishAsync(CvpEventBusSubject subject, String eventType, Object payload) {
        return publishAsync(subject, eventFactory.create(eventType, payload));
    }

    @Override
    public CompletableFuture<PublishResult> publishDurableAsync(CvpEventBusSubject subject, CloudEvent event) {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(event, "event must not be null");
        String natsSubject = NatsSubjectMapper.toPublishSubject(subject);
        NatsMessage message = codec.encode(natsSubject, event, defaultCvpContentMode);
        return jetStream.publishAsync(message)
                .thenApply(ack -> PublishResult.durableConfirmed(
                        event.getId(), natsSubject, ack.getStream(), ack.getSeqno()))
                .exceptionally(ex -> {
                    throw new CvpEventBusException(
                            "Async durable publish failed for CloudEvent id=" + event.getId()
                                    + " on NATS subject '" + natsSubject + "'", ex);
                });
    }

    @Override
    public CompletableFuture<PublishResult> publishDurableAsync(CvpEventBusSubject subject, String eventType, Object payload) {
        return publishDurableAsync(subject, eventFactory.create(eventType, payload));
    }

    @Override
    public PublishResult publishRaw(CvpEventBusSubject subject, RawEvent rawEvent) {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(rawEvent, "rawEvent must not be null");
        String natsSubject = NatsSubjectMapper.toPublishSubject(subject);
        NatsMessage message = codec.encodeRaw(natsSubject, rawEvent);
        connection.publish(message);
        log.debug("Published fire-and-forget RawEvent id={} to NATS subject '{}'",
                rawEvent.eventId(), natsSubject);
        return PublishResult.fireAndForget(rawEvent.eventId(), natsSubject);
    }

    @Override
    public PublishResult publishRawDurable(CvpEventBusSubject subject, RawEvent rawEvent) {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(rawEvent, "rawEvent must not be null");
        String natsSubject = NatsSubjectMapper.toPublishSubject(subject);
        try {
            NatsMessage message = codec.encodeRaw(natsSubject, rawEvent);
            PublishAck ack = jetStream.publish(message);
            log.debug("Published durable RawEvent id={} to NATS subject '{}' (stream={}, seq={})",
                    rawEvent.eventId(), natsSubject, ack.getStream(), ack.getSeqno());
            return PublishResult.durableConfirmed(rawEvent.eventId(), natsSubject, ack.getStream(), ack.getSeqno());
        } catch (IOException | JetStreamApiException ex) {
            throw new CvpEventBusException(
                    "Failed to durably publish RawEvent id=" + rawEvent.eventId()
                            + " to NATS JetStream subject '" + natsSubject + "'", ex);
        }
    }

    @Override
    public CompletableFuture<PublishResult> publishRawAsync(CvpEventBusSubject subject, RawEvent rawEvent) {
        return CompletableFuture.supplyAsync(() -> publishRaw(subject, rawEvent));
    }

    @Override
    public CompletableFuture<PublishResult> publishRawDurableAsync(CvpEventBusSubject subject, RawEvent rawEvent) {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(rawEvent, "rawEvent must not be null");
        String natsSubject = NatsSubjectMapper.toPublishSubject(subject);
        NatsMessage message = codec.encodeRaw(natsSubject, rawEvent);
        return jetStream.publishAsync(message)
                .thenApply(ack -> PublishResult.durableConfirmed(
                        rawEvent.eventId(), natsSubject, ack.getStream(), ack.getSeqno()))
                .exceptionally(ex -> {
                    throw new CvpEventBusException(
                            "Async durable raw publish failed for RawEvent id=" + rawEvent.eventId()
                                    + " on NATS subject '" + natsSubject + "'", ex);
                });
    }
}
