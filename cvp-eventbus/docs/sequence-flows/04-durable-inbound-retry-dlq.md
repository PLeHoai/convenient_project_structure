# 04. Durable Inbound Processing, Retry (nack), & Poison-Pill DLQ (term)

Traces at-least-once JetStream Pull delivery, explicit `NatsAckContext` handling, automatic acknowledgment when a handler returns normally, transient redelivery backoff via `RetryableEventException`, and permanent poison-pill termination (`term` + DLQ routing) for `NonRetryableEventException` and `EventSerializationException`.

## Sequence Diagram

```mermaid
sequenceDiagram
    autonumber

    box rgb(241, 245, 249) NATS JetStream & Container
        participant JS as NATS JetStream Server
        participant Cont as NatsEventConsumerContainer
        participant Ack as NatsAckContext
        participant Codec as NatsCloudEventCodec
    end

    box rgb(239, 246, 255) Dispatch & Serializer
        participant Router as EventHandlerDispatcher
        participant Mdc as EventMdcContext
        participant Ser as CompositeEventSerializer / cvp-proto
    end

    box rgb(248, 250, 252) Durable Handler
        participant Handler as Durable(Typed)CvpEventHandler
    end

    JS->>Cont: MessageConsumer delivers JetStream Message (Pull batch)
    activate Cont
    Cont->>Cont: submitBounded(Semaphore, Virtual Thread) and inFlight++
    Cont->>Ack: new NatsAckContext(message) [AtomicBoolean finalized = false]

    Cont->>Codec: decode(message)
    alt Corrupt headers or invalid structured envelope
        Codec--xCont: throws EventSerializationException (extends NonRetryableEventException)
        Cont->>JS: routeRawToDlq(config, rawMessage, reason) [jetStream.publish]
        Cont->>Ack: term(reason)
        Ack->>JS: message.term()
    else Valid CloudEvent envelope
        Codec-->>Cont: CloudEvent
        Cont->>Router: dispatchDurable(handler, event, ack)
        activate Router
        Router->>Mdc: open(event)
        activate Mdc

        opt Typed handler (DurableTypedCvpEventHandler)
            Router->>Ser: deserializeData(event, payloadType)
            Note right of Ser: Corrupt Protobuf/JSON bytes throw EventSerializationException
            Ser-->>Router: T payload
        end

        Router->>Handler: handle(event [, payload], ack)
        activate Handler
        opt Long-running task
            Handler->>Ack: ack.inProgress()
            Ack->>JS: message.inProgress() [Extends AckWait]
        end

        alt Happy Path (Normal Return)
            opt Handler calls ack.ack() explicitly
                Handler->>Ack: ack.ack()
                Ack->>JS: message.ack()
            end
            Handler-->>Router: return
            Router-->>Cont: completed
            opt !ack.isAcknowledged()
                Cont->>Ack: ack.ack() [Container auto-ack]
                Ack->>JS: message.ack()
            end
        else Transient Failure (RetryableEventException)
            Handler--xCont: throws RetryableEventException(retryDelay)
            Cont->>Ack: ack.nack(retryDelay or config.nakDelay())
            Ack->>JS: message.nakWithDelay(delay)
            Note over JS: JetStream redelivers after delay (up to maxDeliver)
        else Permanent Failure / Poison Pill (NonRetryableEventException or EventSerializationException)
            Handler--xCont: throws NonRetryableEventException
            Cont->>JS: routeEventToDlq(config, decodedEvent, reason) [cvp-dlq-* headers]
            Cont->>Ack: ack.term(reason)
            Ack->>JS: message.term()
            Note over JS: JetStream stops redelivering poison pill immediately
        else Unexpected RuntimeException
            Handler--xCont: throws RuntimeException
            Cont->>Ack: ack.nack(config.nakDelay())
            Ack->>JS: message.nakWithDelay(config.nakDelay())
        end
        deactivate Handler
        Mdc->>Mdc: Scope.close() [Restore MDC in finally]
        deactivate Mdc
        deactivate Router
    end

    Cont->>Cont: inFlight-- and concurrencyGuard.release()
    deactivate Cont
```

## Participating Layers & Classes

| Layer | Java Classes | Key Responsibility |
| --- | --- | --- |
| Broker Container | `NatsEventConsumerContainer`, `NatsAckContext` | Ensures idempotent `ack`/`nack`/`inProgress`/`term` and routes poison pills to DLQ |
| Exception Taxonomy | `RetryableEventException`, `NonRetryableEventException`, `EventSerializationException` | Separates transient retries from non-retryable poison pills |
| Dispatch & Serialization | `EventHandlerDispatcher`, `EventMdcContext`, `ProtobufEventSerializer`, `JsonEventSerializer` | Binds MDC, decodes payload via `cvp-proto` / Jackson 3, invokes handler |
| Application | `DurableCvpEventHandler`, `DurableTypedCvpEventHandler<T>` | Processes durable events with optional explicit `AckContext` control |
