# 02. Outbound Event Publishing (JSON, cvp-proto, Binary & Structured)

Traces how a consuming service publishes a domain object (either a `cvp-proto` Protobuf `MessageLite` or a Jackson 3 POJO/record) through `CvpEventPublisher`, builds a CloudEvents v1.0 envelope with defaults, encodes it via `NatsCloudEventCodec` in Binary or Structured Mode, and delivers it over Core NATS or JetStream.

## Sequence Diagram

```mermaid
sequenceDiagram
    autonumber

    box rgb(248, 250, 252) Application & Publisher
        participant App as Domain Service
        participant Pub as NatsEventPublisher
        participant Factory as CloudEventFactory
        participant Mdc as EventMdcContext
    end

    box rgb(239, 246, 255) Serializer & cvp-proto
        participant Comp as CompositeEventSerializer
        participant Proto as ProtobufEventSerializer + cvp-proto
        participant Json as JsonEventSerializer (Jackson 3)
    end

    box rgb(241, 245, 249) NATS Codec & Broker
        participant Codec as NatsCloudEventCodec
        participant Nats as NATS Core / JetStream
    end

    App->>Pub: publishDurable(subject, eventType, payload)
    activate Pub
    Pub->>Factory: create(eventType, payload)
    activate Factory
    Factory->>Comp: serializeData(payload)
    activate Comp

    alt payload instanceof MessageLite (Protobuf)
        Comp->>Proto: serializeData(payload)
        Proto->>Proto: protoCodec.toBytes(messageLite)
        Proto-->>Comp: BytesCloudEventData
        Factory->>Comp: resolveDataSchema(payload)
        Comp->>Proto: schemaResolver.resolveDataSchemaUri(messageLite)
        Proto-->>Factory: urn:protobuf:{descriptor.fullName}
        Note over Factory: datacontenttype = "application/protobuf"
    else POJO / Java record (JSON)
        Comp->>Json: serializeData(payload)
        Json->>Json: objectMapper.writeValueAsBytes(payload)
        Json-->>Comp: BytesCloudEventData
        Note over Factory: datacontenttype = "application/json"
    end

    deactivate Comp
    Factory-->>Pub: CloudEvent v1.0 (id, source, type, time, data, dataschema)
    deactivate Factory

    Pub->>Pub: NatsSubjectMapper.toPublishSubject(subject)
    Note over Pub: Rejects wildcards (* or >) on publish

    Pub->>Mdc: open(event) [ce_id, ce_type, ce_source, correlationid, traceparent]
    activate Mdc
    Pub->>Codec: encode(natsSubject, event, defaultCvpContentMode)
    activate Codec

    alt cvpContentMode == BINARY (Default)
        Codec->>Codec: Map ce-specversion, ce-id, ce-source, ce-type, ce-* to NATS Headers
        Codec->>Codec: Set Content-Type = datacontenttype and body = event.getData().toBytes()
    else cvpContentMode == STRUCTURED
        Codec->>Comp: resolveStructuredSerializer(event).serializeStructured(event)
        Comp-->>Codec: CloudEvent wire bytes (JSON or Protobuf format)
        Codec->>Codec: Set Content-Type = application/cloudevents+{json|protobuf}
    end

    Codec-->>Pub: NatsMessage
    deactivate Codec

    alt publish() [Fire-and-Forget]
        Pub->>Nats: connection.publish(natsMessage)
        Pub-->>App: PublishResult.fireAndForget(eventId, natsSubject)
    else publishDurable() [JetStream Confirmed]
        Pub->>Nats: jetStream.publish(natsMessage)
        Nats-->>Pub: PublishAck (stream, seqno)
        Pub-->>App: PublishResult.durableConfirmed(eventId, natsSubject, stream, seqno)
    end

    Mdc->>Mdc: Scope.close() [Restore prior SLF4J MDC]
    deactivate Mdc
    deactivate Pub
```

## Participating Layers & Classes

| Layer | Java Classes | Key Responsibility |
| --- | --- | --- |
| Application | Domain Service | Calls `publish`, `publishDurable`, or `*Async` with `CvpEventBusSubject` |
| API & Observability | `CvpCloudEventFactory`, `EventMdcContext`, `PublishResult` | Populates CloudEvents v1.0 defaults, binds SLF4J MDC, returns typed receipt |
| Serialization | `CompositeEventSerializer`, `ProtobufEventSerializer`, `JsonEventSerializer`, `ProtoCodec`, `ProtoSchemaResolver` | Encodes domain payload bytes and resolves `urn:protobuf:*` `dataschema` |
| Broker Adapter | `NatsEventPublisher`, `NatsSubjectMapper`, `NatsCloudEventCodec` | Validates concrete subject, applies Binary/Structured wire binding, publishes to Core or JetStream |
