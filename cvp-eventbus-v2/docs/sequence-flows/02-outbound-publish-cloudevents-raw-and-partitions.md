# 02. Outbound Publish: CloudEvents, RawEvent & Partition Routing

End-to-end outbound publishing through `CvpEventPublisher` and `NatsEventPublisher`: resolving strongly typed `CvpEventBusSubject` destinations (including deterministic partition hashing to `<subject>.partition.<index>`), serializing Protobuf payloads generated from root `./proto/` or Jackson 3 JSON payloads, encoding CloudEvents v1.0 Binary/Structured or RawEvent wire frames, and publishing to Core NATS or JetStream.

## Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    participant SVC as Domain Service
    participant SUB as CvpEventBusSubjects
    participant PUB as NatsEventPublisher
    participant FAC as CvpCloudEventFactory
    participant SER as CompositeEventSerializer
    participant CODEC as NatsCloudEventCodec
    participant NATS as NATS Core / JetStream

    SVC->>SUB: buildFrom(OrderPrefix, OrderSubject)
    opt Partitioned destination (P > 1)
        SVC->>SUB: resolvePartitionForKey(subject, orderId, partitions)
        SUB-->>SVC: CvpEventBusSubject ("cvp.orders.created.partition.2")
    end

    alt CloudEvents v1.0 Publish (Typed Payload)
        SVC->>PUB: publishDurable(subject, eventType, protoOrderEvent)
        PUB->>FAC: create(eventType, protoOrderEvent, extensions)
        FAC->>SER: serializeData(protoOrderEvent)
        Note right of SER: ProtobufEventSerializer uses cvp-proto<br/>generated from root ./proto/ (application/protobuf)
        SER-->>FAC: CloudEventData + dataschema URN
        FAC-->>PUB: CloudEvent (specversion=1.0, id, source, time)
        PUB->>CODEC: encode(natsSubject, cloudEvent, CvpContentMode)
        CODEC-->>PUB: NatsMessage (ce-* headers + Nats-Msg-Id + bytes)
    else RawEvent Publish (Zero CloudEvents Overhead)
        SVC->>PUB: publishRawDurable(subject, RawEvent(eventId, bytes))
        PUB->>CODEC: encodeRaw(natsSubject, rawEvent)
        CODEC-->>PUB: NatsMessage (x-cvp-event-id + Nats-Msg-Id + raw bytes)
    end

    alt Durable Publish (JetStream)
        PUB->>NATS: jetStream.publish(natsMessage)
        NATS-->>PUB: PublishAck (stream, seq, duplicate)
        PUB-->>SVC: PublishResult(eventId, subject, stream, seq)
    else Fire-and-Forget Publish (Core NATS)
        PUB->>NATS: connection.publish(natsMessage)
        PUB-->>SVC: PublishResult(eventId, subject, null, -1)
    end
```

## Participating Layers & Classes

| Layer | Java Classes | Key Responsibility |
| --- | --- | --- |
| Typed Subject Registry | `CvpEventBusSubject`, `CvpEventBusSubjectPrefix`, `CvpEventBusSubjects`, `NatsSubjectMapper` | Broker-agnostic typed subject tokens forbidding publish wildcards and computing deterministic `<subject>.partition.<index>` destinations (NATS adapter shown). |
| Event Factory & Codecs | `CvpCloudEventFactory`, `CompositeEventSerializer`, `ProtobufEventSerializer`, `JsonEventSerializer`, `CvpEventSerializationException` | Auto-populates CloudEvents v1.0 attributes and serializes Protobuf/JSON payloads; throws `CvpEventSerializationException` synchronously before broker send on encoding errors. |
| Wire Transport | `NatsCloudEventCodec`, `NatsEventPublisher`, `PublishResult`, `CvpEventBusException` | Encodes Binary (`ce-*` headers), Structured (`application/cloudevents+*`), or `RawEvent` frames; sync durable publish throws `CvpEventBusException` on I/O/JetStream errors and async durable publish completes the returned `CompletableFuture` exceptionally wrapped in `CvpEventBusException`. |
