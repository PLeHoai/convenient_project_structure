# 03. Durable Batch, Two-Phase Idempotency, Ack/Nak & MaxDeliver DLQ

Full durable JetStream batch execution inside `NatsDurableEventConsumerManager`: fetching up to `batchSize()` messages, running automatic `inProgress()` heartbeats, executing two-phase `"0"` → `"1"` idempotency checks, delegating final ack/nak selection to `handle(...)` / `handleRaw(...)`, and routing messages exceeding `maxDeliver` (default `3`) or throwing `CvpNonRetryableEventException` to `<subject>.dlq` + `term()`.

## Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    participant JS as NATS JetStream
    participant DM as NatsDurableEventConsumerManager
    participant HB as Heartbeat Scheduler
    participant IDEM as CvpEventBusIdempotencyStore
    participant H as CvpEventHandler
    participant DLQ as JetStream DLQ (<subject>.dlq)

    DM->>JS: fetch(maxMessages=batchSize, expiresIn=fetchTimeout)
    JS-->>DM: List<Message> (batch)
    DM->>HB: scheduleAtFixedRate(inProgress(), heartbeatInterval)

    loop Decode & Phase-1 Idempotency Guard
        DM->>DM: codec.decode(msg) or codec.decodeRaw(msg)
        alt Decode failure (Poison Pill)
            DM->>DLQ: publish(strip Nats-Msg-Id, cvp-dlq-reason)
            DM->>JS: msg.term()
        else useIdempotencyStore() == true
            DM->>IDEM: isAlreadyProcessed(durableName::eventId)
            alt Value == "1" (Already Completed)
                DM->>JS: msg.ack() [skip handler]
            else Value == null or "0" (Eligible)
                DM->>IDEM: markInProgress(key, "0", ttl)
            end
        end
    end

    DM->>H: handle(List<CloudEvent>) or handleRaw(List<RawEvent>)

    alt Returns normally (null=ACK all | []=NAK all | subset=partial ACK/NAK)
        DM->>DM: BatchAckDecision.evaluate(pending, ackedIds, effectiveMaxDeliver)
        loop Items in decision.toAck()
            opt useIdempotencyStore() == true
                DM->>IDEM: markProcessed(key, "1", ttl)
            end
            DM->>JS: msg.ack()
        end
        loop Items in decision.toNak() (deliveredCount < maxDeliver)
            DM->>JS: msg.nakWithDelay(effectiveNakDelay)
        end
        loop Items in decision.toDlq() (deliveredCount >= maxDeliver)
            DM->>DLQ: publish(strip Nats-Msg-Id, cvp-dlq-delivery-count)
            DM->>JS: msg.term()
        end
    else Throws CvpNonRetryableEventException (incl. CvpEventSerializationException)
        Note over DM,DLQ: Entire pending batch affected; idempotency stays "0"
        loop Every item in pending
            DM->>DLQ: publish(strip Nats-Msg-Id, cvp-dlq-reason=ex.getMessage())
            DM->>JS: msg.term() [zero retries]
        end
    else Throws CvpRetryableEventException (optional retryDelay)
        Note over DM,JS: delay = ex.retryDelay().orElse(defaultNakDelay); idempotency stays "0"
        DM->>DM: BatchAckDecision.evaluate(pending, Set.of(), effectiveMaxDeliver)
        DM->>JS: nakWithDelay(delay) or DLQ + term() if >= maxDeliver
    else Throws other RuntimeException
        Note over DM,JS: Uses defaultNakDelay; idempotency stays "0"
        DM->>DM: BatchAckDecision.evaluate(pending, Set.of(), effectiveMaxDeliver)
        DM->>JS: nakWithDelay(defaultNakDelay) or DLQ + term() if >= maxDeliver
    end

    DM->>HB: cancel(heartbeatTask)
```

## Participating Layers & Classes

| Layer | Java Classes | Key Responsibility |
| --- | --- | --- |
| Durable Pull Manager | `NatsDurableEventConsumerManager`, `BatchAckDecision`, `EventMdcContext` | Fetches pull batches on Virtual Threads, manages heartbeats, evaluates user-finalized ack/nak/DLQ partitions, honors `CvpRetryableEventException#retryDelay()`, and propagates SLF4J MDC context. |
| Two-Phase Idempotency | `CvpEventBusIdempotencyStore`, `IdempotencyKeyBuilder`, `NatsKvIdempotencyStore`, `RedisIdempotencyStore`, `InMemoryIdempotencyStore` | Transitions keys `null/"0"` → `"0"` before execution and `"0"` → `"1"` before ACK; leaves keys at `"0"` on retry/DLQ/failure. Store I/O errors throw `CvpEventBusException` and trigger worker backoff + `ackWait` redelivery. |
| Business Handler | `CvpEventHandler`, `RawEvent`, `CvpRetryableEventException`, `CvpNonRetryableEventException`, `CvpEventSerializationException` | Shared broker-agnostic contracts. Return `null`, `List.of()`, or a subset for per-item isolation; throwing affects all pending items in the batch. |
| DLQ Routing | `NatsCloudEventCodec`, `CvpEventBusSubjects.dlqOf(...)` | Strips `Nats-Msg-Id` so JetStream never deduplicates DLQ writes, attaches `cvp-dlq-*` diagnostics headers, and calls `term()`. |
