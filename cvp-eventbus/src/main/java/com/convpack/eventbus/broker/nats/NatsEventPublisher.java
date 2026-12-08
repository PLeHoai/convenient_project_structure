package com.convpack.eventbus.broker.nats;

import com.convpack.eventbus.api.CloudEventFactory;
import com.convpack.eventbus.api.ContentMode;
import com.convpack.eventbus.api.CvpEventBusSubject;
import com.convpack.eventbus.api.CvpEventPublisher;
import com.convpack.eventbus.api.PublishResult;
import com.convpack.eventbus.api.exception.EventBusException;
import com.convpack.eventbus.observability.EventMdcContext;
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
 * NATS-backed {@link CvpEventPublisher} supporting Core NATS (fire-and-forget)
 * and NATS JetStream (durable, broker-confirmed {@link PublishAck}).
 *
 * <p>Thread-safe.
 */
public final class NatsEventPublisher implements CvpEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(NatsEventPublisher.class);

    private final Connection connection;
    private final JetStream jetStream;
    private final NatsCloudEventCodec codec;
    private final CloudEventFactory eventFactory;
    private final ContentMode defaultContentMode;

    /**
     * Creates a NATS publisher backed by the provided {@link Connection}.
     *
     * @param connection         active NATS connection
     * @param codec              CloudEvents-to-NATS protocol codec
     * @param eventFactory       factory used by convenience payload overloads
     * @param defaultContentMode default wire mode ({@link ContentMode#BINARY} recommended)
     */
    public NatsEventPublisher(
            Connection connection,
            NatsCloudEventCodec codec,
            CloudEventFactory eventFactory,
            ContentMode defaultContentMode
    ) {
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.codec = Objects.requireNonNull(codec, "codec must not be null");
        this.eventFactory = Objects.requireNonNull(eventFactory, "eventFactory must not be null");
        this.defaultContentMode = Objects.requireNonNull(defaultContentMode, "defaultContentMode must not be null");
        try {
            this.jetStream = connection.jetStream();
        } catch (IOException ex) {
            throw new EventBusException("Failed to initialize NATS JetStream context", ex);
        }
    }

    @Override
    public PublishResult publish(CvpEventBusSubject subject, CloudEvent event) {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(event, "event must not be null");
        String natsSubject = NatsSubjectMapper.toPublishSubject(subject);

        try (EventMdcContext.Scope ignored = EventMdcContext.open(event)) {
            NatsMessage message = codec.encode(natsSubject, event, defaultContentMode);
            connection.publish(message);
            log.debug("Published fire-and-forget CloudEvent id={} type={} to NATS subject '{}'",
                    event.getId(), event.getType(), natsSubject);
            return PublishResult.fireAndForget(event.getId(), natsSubject);
        }
    }

    @Override
    public PublishResult publish(CvpEventBusSubject subject, String eventType, Object payload) {
        CloudEvent event = eventFactory.create(eventType, payload);
        return publish(subject, event);
    }

    @Override
    public PublishResult publishDurable(CvpEventBusSubject subject, CloudEvent event) {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(event, "event must not be null");
        String natsSubject = NatsSubjectMapper.toPublishSubject(subject);

        try (EventMdcContext.Scope ignored = EventMdcContext.open(event)) {
            NatsMessage message = codec.encode(natsSubject, event, defaultContentMode);
            PublishAck ack = jetStream.publish(message);
            log.debug("Published durable CloudEvent id={} type={} to NATS subject '{}' (stream={}, seq={})",
                    event.getId(), event.getType(), natsSubject, ack.getStream(), ack.getSeqno());
            return PublishResult.durableConfirmed(event.getId(), natsSubject, ack.getStream(), ack.getSeqno());
        } catch (IOException | JetStreamApiException ex) {
            throw new EventBusException(
                    "Failed to durably publish CloudEvent id=" + event.getId()
                            + " to NATS JetStream subject '" + natsSubject + "'", ex);
        }
    }

    @Override
    public PublishResult publishDurable(CvpEventBusSubject subject, String eventType, Object payload) {
        CloudEvent event = eventFactory.create(eventType, payload);
        return publishDurable(subject, event);
    }

    @Override
    public CompletableFuture<PublishResult> publishAsync(CvpEventBusSubject subject, CloudEvent event) {
        return CompletableFuture.supplyAsync(() -> publish(subject, event));
    }

    @Override
    public CompletableFuture<PublishResult> publishAsync(CvpEventBusSubject subject, String eventType, Object payload) {
        CloudEvent event = eventFactory.create(eventType, payload);
        return publishAsync(subject, event);
    }

    @Override
    public CompletableFuture<PublishResult> publishDurableAsync(CvpEventBusSubject subject, CloudEvent event) {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(event, "event must not be null");
        String natsSubject = NatsSubjectMapper.toPublishSubject(subject);

        NatsMessage message = codec.encode(natsSubject, event, defaultContentMode);
        return jetStream.publishAsync(message)
                .thenApply(ack -> PublishResult.durableConfirmed(
                        event.getId(), natsSubject, ack.getStream(), ack.getSeqno()))
                .exceptionally(ex -> {
                    throw new EventBusException(
                            "Async durable publish failed for CloudEvent id=" + event.getId()
                                    + " on NATS subject '" + natsSubject + "'", ex);
                });
    }

    @Override
    public CompletableFuture<PublishResult> publishDurableAsync(CvpEventBusSubject subject, String eventType, Object payload) {
        CloudEvent event = eventFactory.create(eventType, payload);
        return publishDurableAsync(subject, event);
    }
}
