# 03. Fire-and-Forget Inbound Processing (Core NATS)

Traces how an ephemeral, at-most-once Core NATS message arrives on a `Dispatcher`, passes through Virtual Thread concurrency bounding, decodes CloudEvents headers/body, binds SLF4J MDC, deserializes typed payloads via `cvp-proto` or Jackson 3, and invokes `CvpEventHandler` or `TypedCvpEventHandler<T>`.

## Sequence Diagram

```mermaid
sequenceDiagram
    autonumber

    box rgb(241, 245, 249) NATS Core & Container
        participant Nats as NATS Server (Core)
        participant Disp as Core Dispatcher
        participant Cont as NatsEventConsumerContainer
        participant Codec as NatsCloudEventCodec
    end

    box rgb(239, 246, 255) Dispatch, MDC & Serializer
        participant Router as EventHandlerDispatcher
        participant Mdc as EventMdcContext
        participant Ser as CompositeEventSerializer / cvp-proto
    end

    box rgb(248, 250, 252) Application Handler
        participant Handler as CvpEventHandler / TypedCvpEventHandler
    end

    Nats->>Disp: Deliver Core NATS Message (optional queueGroup load-balance)
    Disp->>Cont: submitBounded(concurrencyGuard, task)
    activate Cont
    Cont->>Cont: concurrencyGuard.acquire() [Semaphore(config.concurrency())]
    Cont->>Cont: inFlight.incrementAndGet()
    Cont->>Cont: virtualExecutor.execute(handleCoreMessage)

    Cont->>Codec: decode(message)
    activate Codec
    alt Content-Type starts with application/cloudevents+
        Codec->>Ser: deserializeStructured(body, contentType)
        Ser-->>Codec: CloudEvent
    else Binary Mode (ce-* / ce_* headers)
        Codec->>Codec: Validate ce-id, ce-source, ce-type, ce-specversion
        Codec->>Codec: Extract custom ce-* extensions + wrap body bytes
    end
    Codec-->>Cont: CloudEvent
    deactivate Codec

    Cont->>Router: dispatchFireAndForget(handler, event)
    activate Router
    Router->>Mdc: open(event) [Set ce_id, ce_type, ce_source, correlationid, traceparent]
    activate Mdc

    alt handler instanceof CvpEventHandler (Raw)
        Router->>Handler: handle(event)
        Handler-->>Router: return
    else handler instanceof TypedCvpEventHandler (Typed)
        Router->>Ser: deserializeData(event, handler.payloadType())
        activate Ser
        alt Protobuf MessageLite
            Ser->>Ser: ProtoParserRegistry.getParser(type) [Cached] then parseFrom(bytes)
        else JSON POJO / record
            Ser->>Ser: ObjectMapper.readValue(bytes, type)
        end
        Ser-->>Router: T payload
        deactivate Ser
        Router->>Handler: handle(event, payload)
        Handler-->>Router: return
    end

    Mdc->>Mdc: Scope.close() [Restore MDC in finally]
    deactivate Mdc
    Router-->>Cont: completed
    deactivate Router

    opt NonRetryableEventException or EventSerializationException thrown
        Cont->>Cont: log.error(...)
        opt config.dlqSubject() configured
            Cont->>Nats: routeRawToDlq(config, originalMsg, reason)
        end
    end

    Cont->>Cont: inFlight.decrementAndGet() and concurrencyGuard.release()
    deactivate Cont
```

## Participating Layers & Classes

| Layer | Java Classes | Key Responsibility |
| --- | --- | --- |
| Broker Container | `NatsEventConsumerContainer`, `NatsCloudEventCodec` | Bounds Virtual Thread concurrency via `Semaphore`, decodes Binary/Structured CloudEvent |
| Dispatch & MDC | `EventHandlerDispatcher`, `EventMdcContext` | Scopes SLF4J MDC safely for Virtual Threads and routes by handler interface |
| Serialization | `CompositeEventSerializer`, `ProtoParserRegistry`, `JsonEventSerializer` | Zero-reflection cached Protobuf parsing (`cvp-proto`) or Jackson 3 JSON decoding |
| Application | `CvpEventHandler`, `TypedCvpEventHandler<T>` | Executes business logic without manual broker acknowledgment |
