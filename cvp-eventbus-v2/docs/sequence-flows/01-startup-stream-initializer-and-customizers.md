# 01. Startup, Stream Initializer & Customizer Provisioning

Ordered two-phase Spring Boot `SmartLifecycle` startup in `cvp-eventbus-v2`: Phase 1 executes declarative `CvpEventBusDurableStreamInitializer` beans via `CvpNatsStreamInitializerManager` first, then Phase 2 validates every `CvpEventHandler` + `CvpNatsHandlerConfigCustomizer` contract via `HandlerContractValidator` and starts durable and non-durable NATS consumer managers with wildcard-aware subject merging.

## Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    participant SB as Spring Boot Context
    participant LC as CvpEventBusV2Lifecycle
    participant VAL as HandlerContractValidator
    participant SIM as CvpNatsStreamInitializerManager
    participant DM as NatsDurableEventConsumerManager
    participant NDM as NatsNonDurableEventConsumerManager
    participant JS as NATS JetStream / Core

    SB->>LC: start() [SmartLifecycle]

    rect rgb(239, 246, 255)
        Note over LC,JS: Phase 1 — Declarative Durable Stream Initialization
        LC->>VAL: validateAllStreamInitializers(initializers)
        VAL->>VAL: verify brokerType, streamName, subjects, customizer.validate()
        LC->>SIM: initializeStreams(initializers)
        loop For each NATS initializer
            SIM->>JS: getStreamInfo(streamName)
            alt Stream missing (10059)
                SIM->>JS: addStream(CvpNatsStreamConfigCustomizer -> StreamConfiguration)
            else Stream exists & autoUpdate=true
                SIM->>JS: updateStream(mergedSubjects, immutable StorageType preserved)
            end
        end
    end

    rect rgb(248, 250, 252)
        Note over LC,JS: Phase 2 — Handler Validation & Consumer Manager Startup
        LC->>VAL: validateAll(handlers)
        VAL->>VAL: enforce handle() vs handleRaw(), brokerType match & customizer.validate()
        LC->>DM: start(handlers)
        loop For each durable NATS handler
            DM->>DM: resolve CvpNatsHandlerConfigCustomizer & partition subjects (.partition.0..P-1 + .dlq)
            DM->>JS: resolveTargetStreamName() + wildcard-aware ensureStreamProvisioned()
            DM->>JS: createOrUpdateConsumer(toConsumerConfiguration [AckPolicy.Explicit])
            DM->>DM: spawn numberOfInstances() Virtual Thread pull workers
        end
        LC->>NDM: start(handlers)
        loop For each non-durable NATS handler
            NDM->>JS: subscribe(natsSubject, queueGroup)
            NDM->>NDM: spawn numberOfInstances() Virtual Thread micro-batch workers
        end
    end
```

## Participating Layers & Classes

| Layer | Java Classes | Key Responsibility |
| --- | --- | --- |
| Spring Lifecycle | `CvpEventBusV2AutoConfiguration`, `CvpEventBusV2Lifecycle`, `EventBusV2Properties` | Discovers initializers, handlers, customizers, and managers across all registered `CvpBrokerType` backends; guarantees Phase 1 stream creation completes before Phase 2 consumer binding. |
| Contract Validation | `HandlerContractValidator`, `CvpInvalidEventHandlerException` | Fails fast (shared contract for all brokers) if `useCloudEvent()` mismatches `handle()`/`handleRaw()`, numeric bounds fail, or customizer `brokerType()`/`validate()` fails. |
| Stream Provisioning | `CvpEventBusDurableStreamInitializer`, `CvpNatsStreamConfigCustomizer`, `CvpNatsStreamInitializerManager`, `CvpEventBusException` | Creates or safely updates JetStream streams while protecting immutable `StorageType` and existing subjects; throws `CvpEventBusException` on broker I/O or JetStream API errors. |
| Consumer Provisioning | `CvpNatsHandlerConfigCustomizer`, `NatsDurableEventConsumerManager`, `NatsNonDurableEventConsumerManager`, `NatsSubjectMapper` | Auto-discovers initialized streams, merges only uncovered partition/DLQ subjects via `isCoveredBy(...)`, enforces `AckPolicy.Explicit`, and launches Virtual Thread workers; throws `CvpInvalidEventHandlerException` on wrong customizer type or `CvpEventBusException` on provisioning failure. |
