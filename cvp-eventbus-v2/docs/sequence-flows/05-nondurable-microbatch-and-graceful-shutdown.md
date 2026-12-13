# 05. Non-Durable Core Micro-Batch & Graceful Shutdown Drain

Fire-and-forget Core NATS micro-batching in `NatsNonDurableEventConsumerManager` (queue-group load balancing, `batchWindow` accumulation, optional two-phase idempotency, and subscription self-healing) followed by ordered `SmartLifecycle` graceful shutdown draining all in-flight durable and non-durable batches before closing the NATS connection.

## Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    participant NATS as Core NATS
    participant NDM as NatsNonDurableEventConsumerManager
    participant H as Non-Durable CvpEventHandler
    participant SB as Spring Boot Shutdown
    participant LC as CvpEventBusV2Lifecycle
    participant DM as NatsDurableEventConsumerManager

    Note over NATS,H: Runtime Core NATS Micro-Batching
    NATS-->>NDM: first Message arrives on subscription (queueGroup)
    loop While batch.size() < batchSize && within batchWindow
        NDM->>NATS: subscription.nextMessage(remainingWindow)
    end
    NDM->>H: handle(batch) or handleRaw(batch)
    H-->>NDM: returned (updates optional idempotency store)
    NDM->>NDM: sleepInterruptibly(consumeDelay)

    Note over SB,DM: Graceful Application Shutdown
    SB->>LC: stop(callback) [SmartLifecycle]
    LC->>DM: stop(shutdownDrainTimeout)
    DM->>DM: running = false, cancel worker fetch futures
    DM->>DM: awaitInFlightDrain(inFlightBatches == 0)
    DM->>DM: shutdown heartbeat & Virtual Thread executors

    LC->>NDM: stop(shutdownDrainTimeout)
    NDM->>NATS: unsubscribe active Core subscriptions
    NDM->>NDM: awaitInFlightDrain(inFlightBatches == 0)
    NDM->>NDM: shutdown Virtual Thread executor

    LC-->>SB: callback.run()
    SB->>NATS: connection.close() [@Bean destroyMethod]
```

## Participating Layers & Classes

| Layer | Java Classes | Key Responsibility |
| --- | --- | --- |
| Non-Durable Manager | `NatsNonDurableEventConsumerManager`, `CvpNatsHandlerConfigCustomizer` | Applies `queueGroup`, `fetchTimeout`, `batchWindow`, and `consumerRegenBackoff` overrides for high-throughput ephemeral Core NATS handlers. |
| Graceful Shutdown | `CvpEventBusV2Lifecycle`, `NatsDurableEventConsumerManager`, `NatsNonDurableEventConsumerManager` | Stops accepting new batches, awaits active in-flight batch completion up to `shutdown-drain-timeout`, cancels heartbeats, and closes `Connection` last. |
