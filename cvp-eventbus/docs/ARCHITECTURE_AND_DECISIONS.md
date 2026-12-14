# CVP EventBus v1 — Architecture, Data Strategy & Design Decisions

Foundational CloudEvents v1.0 EventBus library (`cvp-eventbus`) offering low-level explicit `AckContext` control, typed/raw handler separation, multi-broker adapters (NATS, Console, Kafka preview), and `NatsHandlerConfigCustomizer` builders.

## System Architecture

```mermaid
flowchart TB
    subgraph App["Spring Boot Host Application"]
        PUB["EventPublisher\n(CloudEvent / Typed Payload)"]
        H1["DurableTypedCvpEventHandler<T>\n(CloudEvent, T, AckContext)"]
        H2["EventHandler\n(Fire-and-Forget)"]
    end

    subgraph Core["cvp-eventbus v1 Runtime"]
        REG["EventHandlerRegistrar\n(SmartLifecycle)"]
        CUST["NatsHandlerConfigCustomizer\n(Builder -> NatsHandlerConfig)"]
        CONT["NatsEventConsumerContainer\n(Pull Loop + Virtual Threads)"]
        SER["CompositeEventSerializer\n(Protobuf + Jackson 3 JSON)"]
    end

    subgraph Broker["Transport Layer"]
        CODEC["NatsCloudEventCodec\n(ce-* Binary / Structured)"]
        NATS[("NATS Core & JetStream\n(jnats 2.27.0)")]
    end

    PUB --> SER --> CODEC --> NATS
    H1 --> CUST --> REG --> CONT --> NATS
    H2 --> CUST
    CONT --> CODEC --> SER
```

### Layered Component Responsibilities

| Layer | Core Types | Responsibility |
| --- | --- | --- |
| Public API (`api`) | `EventPublisher`, `EventHandler`, `DurableEventHandler`, `TypedEventHandler<T>`, `DurableTypedCvpEventHandler<T>`, `AckContext`, `CvpHandlerConfigCustomizer` | Exposes CloudEvents v1.0 directly with explicit per-message `AckContext` (`ack`, `nack`, `inProgress`, `term`). |
| Serialization (`serializer`) | `ProtobufEventSerializer`, `JsonEventSerializer`, `CompositeEventSerializer`, `CvpCloudEventFactory` | Deserializes `CloudEventData` into typed Protobuf messages or Jackson 3 POJOs/records. |
| NATS Adapter (`broker.nats`) | `NatsEventPublisher`, `NatsEventConsumerContainer`, `NatsHandlerConfigCustomizer`, `NatsCloudEventCodec` | Bridges `CvpEventBusSubject` to NATS Core and JetStream pull consumers with explicit ack semantics. |
| Auto-Configuration (`autoconfigure`) | `EventBusAutoConfiguration`, `EventBusProperties`, `EventHandlerRegistrar` | Wires serializers, broker containers, and Spring `SmartLifecycle` startup/drain. |

## Data & Reliability Strategy

### Explicit Per-Message AckContext Semantics (v1)

| Method | JetStream Action | Recommended Trigger |
| --- | --- | --- |
| `ack.ack()` | Positive acknowledgment | Message processed cleanly; advances consumer cursor. |
| `ack.nack(delay)` | Negative acknowledgment with delay | Transient downstream outage (`RetryableEventException`). |
| `ack.inProgress()` | Extends server `ackWait` timer | Long-running work exceeding default `ackWait`. |
| `ack.term()` | Permanently terminates redelivery | Poison pill or schema decode failure (`NonRetryableEventException`) after DLQ forward. |

## Key Architectural Decisions & Trade-Offs

### ADR-V1-001: Direct CloudEvents v1.0 Exposure With Explicit AckContext
**Category:** API & Boundaries
**Status:** Accepted (Superseded for batch ergonomics by v2)
**Chosen Approach:** Expose `io.cloudevents.CloudEvent` and `AckContext` directly in handler signatures rather than hiding them behind a proprietary envelope.
**Why:** Gives power users fine-grained control over every CloudEvents attribute and individual message acknowledgment lifecycle.
**Alternatives Considered:** A custom wrapper envelope was rejected to stay standards-compliant with CloudEvents v1.0 tooling and distributed tracing.

### ADR-V1-002: Pluggable Serialization With Cached Protobuf Parsers
**Category:** Reliability & Data
**Status:** Accepted
**Chosen Approach:** Delegate Protobuf parsing to `cvp-proto`'s `ProtoParserRegistry` and JSON binding to Jackson 3 (`tools.jackson.databind`), routing by `datacontenttype` and target Java type.
**Why:** Avoids reflection overhead on hot paths and keeps Protobuf/JSON codecs decoupled from broker transport code.
**Alternatives Considered:** Reflection-based `parseFrom` per message was rejected due to GC and CPU overhead under high throughput.

### ADR-V1-003: Evolution Toward Declarative Batch Consumers (Why v2 Exists)
**Category:** API & Boundaries
**Status:** Evolved into `cvp-eventbus-v2`
**Chosen Approach:** Keep `cvp-eventbus` v1 stable for per-message `AckContext` use cases while introducing `cvp-eventbus-v2` for declarative batch consumers, built-in two-phase idempotency, stream initializers, automatic `.partition.<index>` scaling, and self-healing consumer regeneration.
**Why:** Many microservice developers only want to configure batch size, partitions, durability, and idempotency declaratively without managing `AckContext` or stream provisioning manually.
**Alternatives Considered:** Breaking v1 public interfaces in place was rejected to avoid disrupting existing v1 consumers.
