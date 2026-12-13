# 04. Self-Healing Durable Consumer Regeneration

Automatic detection and recovery when a JetStream durable consumer or stream is deleted, expired via `inactiveThreshold`, or disrupted during runtime: workers detect broker API/health-probe failures, back off using `consumerRegenBackoff`, re-ensure the stream + `CvpNatsHandlerConfigCustomizer` consumer configuration, and resume pulling without restarting the microservice.

## Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    participant W as Virtual Thread Pull Worker
    participant DM as NatsDurableEventConsumerManager
    participant CUST as CvpNatsHandlerConfigCustomizer
    participant JS as NATS JetStream

    W->>JS: fetch(fetchOptions)
    alt Active fetch fails (consumer deleted / 404)
        JS--xW: JetStreamApiException / JetStreamStatusCheckedException
    else Idle for 4 consecutive empty fetch cycles
        W->>JS: consumerContext.getConsumerInfo()
        JS--xW: JetStreamApiException (consumer missing)
    end

    W->>W: log disruption & reset consumerContext = null
    W->>W: sleepInterruptibly(effectiveConsumerRegenBackoff)

    W->>DM: ensureConsumerContext(binding)
    DM->>DM: acquire provisionLock (ReentrantLock)
    DM->>JS: ensureStreamProvisioned(streamName, partition + DLQ subjects)
    DM->>CUST: toConsumerConfiguration(durableName, filterSubject, maxDeliver, ackWait)
    CUST-->>DM: ConsumerConfiguration (AckPolicy.Explicit enforced)
    DM->>JS: streamContext.createOrUpdateConsumer(consumerConfig)
    JS-->>DM: fresh ConsumerContext
    DM->>DM: release provisionLock

    W->>JS: fetch(fetchOptions) [resumed seamlessly]
    JS-->>W: List<Message>
```

## Participating Layers & Classes

| Layer | Java Classes | Key Responsibility |
| --- | --- | --- |
| Pull Worker Loop | `NatsDurableEventConsumerManager` | Detects deleted consumers both on active pull errors and periodic idle `getConsumerInfo()` health probes without pinning Virtual Threads. |
| Customizer Re-Application | `CvpNatsHandlerConfigCustomizer`, `NatsConsumerSettings` | Rebuilds the exact same `ConsumerConfiguration` (including `backOff`, `inactiveThreshold`, `numReplicas`, `maxDeliver`, and `AckPolicy.Explicit`) upon every regeneration. |
| Concurrency Guard | `ReentrantLock` (`provisionLock`) | Serializes concurrent multi-instance regeneration attempts safely on Java 21 Virtual Threads without carrier thread pinning. |
