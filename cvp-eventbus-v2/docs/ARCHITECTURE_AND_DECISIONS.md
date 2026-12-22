# CVP EventBus v2 — Architecture, Data Strategy & Design Decisions

Declarative, zero-boilerplate CloudEvents v1.0 and Raw-event messaging library for Java 21 and Spring Boot. Its **shared core APIs and reliability contracts are broker-agnostic** (applicable to `NATS`, `KAFKA`, `RABBITMQ`, and future `CvpBrokerType` implementations — **not only NATS.io**). Microservice teams declare business handlers and durable topology using strongly typed subjects and fluent customizer builders while each broker module manages provisioning, batching, heartbeats, two-phase idempotency, user-finalized ack/nak, `Cvp*Exception` routing, self-healing, and graceful shutdown behind the scenes.

### Broker Tech Stack Support

| Broker (`CvpBrokerType`) | Status | Adapter Notes |
| --- | --- | --- |
| **NATS.io (`NATS`)** | **Implemented** | Core NATS (fire-and-forget) + JetStream Pull (durable), `jnats 2.27.0`, `CvpNatsHandlerConfigCustomizer`, `CvpNatsStreamConfigCustomizer`, `NatsKvIdempotencyStore` |
| **Apache Kafka (`KAFKA`)** | **Planned — Not yet implemented** | Reserved enum value; future module will reuse all shared APIs, serializers, idempotency, and `Cvp*Exception` contracts with CloudEvents `ce_` headers |
| **RabbitMQ (`RABBITMQ`)** | **Planned — Not yet implemented** | Reserved enum value; future module will reuse all shared APIs, serializers, idempotency, and `Cvp*Exception` contracts with AMQP `cloudEvents:` properties |

## System Architecture

```mermaid
flowchart TB
    subgraph Host["Spring Boot Host Microservice"]
        SI["CvpEventBusDurableStreamInitializer\n(CvpNatsStreamConfigCustomizer)"]
        EH["CvpEventHandler\n(CvpNatsHandlerConfigCustomizer)"]
        PUB["Domain Service\n(CvpEventPublisher)"]
    end

    subgraph Lifecycle["CvpEventBusV2Lifecycle (SmartLifecycle)"]
        VAL["HandlerContractValidator\n(Method Overrides + Customizer Checks)"]
        SIM["CvpNatsStreamInitializerManager\n(Phase 1: Create/Update Streams)"]
        DM["NatsDurableEventConsumerManager\n(Phase 2: Pull + Heartbeat + Ack/Nak + DLQ)"]
        NDM["NatsNonDurableEventConsumerManager\n(Phase 2: Core Micro-Batch + Queue Group)"]
    end

    subgraph Infra["Serialization, Idempotency & NATS.io"]
        SER["CompositeEventSerializer\n(Root ./proto Protobuf + Jackson 3 JSON)"]
        CODEC["NatsCloudEventCodec\n(Binary / Structured / RawEvent)"]
        IDEM["CvpEventBusIdempotencyStore\n(Custom > NATS_KV / Redis > In-Memory)"]
        NATS[("NATS Core & JetStream\n(Official jnats 2.27.0)")]
    end

    SI -->|"1. Validate & Provision First"| SIM
    SIM -->|"JetStreamManagement"| NATS
    EH -->|"2. Validate Contract & Customizer"| VAL
    VAL --> DM
    VAL --> NDM
    DM -->|"Wildcard-Aware Merge + Pull"| NATS
    NDM -->|"Core Subscribe"| NATS
    DM --> CODEC
    NDM --> CODEC
    DM -->|"Phase 1 ('0') -> Phase 2 ('1')"| IDEM
    NDM -->|"Optional Two-Phase Check"| IDEM
    PUB --> SER --> CODEC --> NATS
```

### Layered Component Responsibilities

| Layer | Core Types | Responsibility |
| --- | --- | --- |
| Pure API (`api`) | `CvpEventHandler`, `CvpEventBusSubject`, `CvpEventBusSubjects`, `CvpEventBusHandlerConfigCustomizer`, `CvpEventBusDurableStreamInitializer`, `CvpEventBusStreamConfigCustomizer`, `CvpEventBusStreamInitializerManager`, `RawEvent` | Zero-dependency Java 21 + `cloudevents-api` public contracts enforcing typed subjects, declarative handler metadata, and broker-typed customizer boundaries. |
| Startup Validation (`validation`) | `HandlerContractValidator` | Fail-fast checks verifying `useCloudEvent()` matches `handle(...)`/`handleRaw(...)`, numeric/duration invariants, and matching `brokerType()` + `validate()` on handler and stream customizers. |
| Serialization (`serializer`, `./proto`) | `ProtobufEventSerializer`, `JsonEventSerializer`, `CompositeEventSerializer`, `CvpCloudEventFactory` | Build-time `protoc` codegen from repository-root `./proto/` via `cvp-proto`, cached `Parser<?>` lookup, Jackson 3 JSON support, and CloudEvents v1.0 Binary/Structured encoding. |
| Idempotency (`idempotency`) | `CvpEventBusIdempotencyStore`, `CvpEventBusIdempotencyCustomStore`, `NatsKvIdempotencyStore`, `RedisIdempotencyStore`, `InMemoryIdempotencyStore` | Two-phase `"0"` (in-progress) → `"1"` (processed) deduplication keyed by `<consumer>::<eventId>` with pluggable custom store precedence. |
| NATS Broker (`broker.nats`) | `CvpNatsStreamInitializerManager`, `CvpNatsStreamConfigCustomizer`, `CvpNatsHandlerConfigCustomizer`, `NatsDurableEventConsumerManager`, `NatsNonDurableEventConsumerManager`, `NatsEventPublisher`, `NatsSubjectMapper` | Full `jnats 2.27` Stream & Consumer configuration wrappers, wildcard-aware subject merging, Virtual Thread pull/core workers, `inProgress()` heartbeats, user-finalized ack/nak, `maxDeliver` → DLQ routing, and self-healing consumer regeneration. |
| Auto-Configuration (`autoconfigure`) | `CvpEventBusV2AutoConfiguration`, `CvpEventBusV2Lifecycle`, `EventBusV2Properties` | Spring Boot 4 auto-wiring, validated `cvp.eventbus.*` properties, ordered Phase 1 (Streams) → Phase 2 (Consumers) startup, and graceful in-flight batch drain on shutdown. |

## Data & Reliability Strategy

### Two-Phase Idempotency State Machine

| Stored Value | Meaning | Manager Action on Incoming Event |
| --- | --- | --- |
| `null` (absent) | Event has never been observed for this consumer | Write `"0"` (in-progress) with `idempotencyTtl()`, invoke handler, promote to `"1"` before broker ACK if handler returns the event as succeeded. |
| `"0"` | Previous attempt started but crashed, timed out, or was NAKed | Safe to re-process: refresh `"0"`, invoke handler, promote to `"1"` before broker ACK on success. |
| `"1"` | Event was already processed and finalized | Skip handler invocation and immediately send broker ACK (prevents duplicate side effects). |

### User-Finalized Batch Ack / Nak & DLQ Rules

| Handler Return Value | Durable Manager Action | Typical Use Case |
| --- | --- | --- |
| `null` | Promote all items to `"1"` (if idempotency enabled) and **ACK all** messages in batch | Standard batch processing where returning cleanly indicates full success. |
| `List.of()` (empty list) | Keep idempotency at `"0"` and **NAK all** messages (or route to DLQ if `deliveredCount >= maxDeliver`) | Strict-order consumers requiring whole-batch redelivery when any item fails. |
| Non-empty subset `List<E>` | Promote returned items to `"1"` + **ACK**; **NAK** omitted items (or route omitted items at `maxDeliver` to `<subject>.dlq` + `term()`) | High-throughput partial-success batches isolating individual bad events without stalling healthy items. |

### Customizer Precedence & Safety Invariants

| Concern | Precedence Order | Enforced Invariant |
| --- | --- | --- |
| `maxDeliver` | `CvpNatsHandlerConfigCustomizer#maxDeliver` → `CvpEventHandler#maxDeliver()` → `3` | Must be `>= 1`; once `deliveredCount >= effectiveMaxDeliver` and still unacknowledged, routed to DLQ + `term()`. |
| Target JetStream Stream | `CvpNatsHandlerConfigCustomizer#streamName` → Existing stream owning subject (from `CvpNatsStreamInitializerManager`) → Derived `CVP_<SUBJECT>` | Prevents JetStream subject-overlap errors when a stream initializer already owns `cvp.orders.>`. |
| `AckPolicy` & Pull Mode | Always `AckPolicy.Explicit` on `NatsDurableEventConsumerManager` | Rejects `AckPolicy.None`, `AckPolicy.All`, and push-only `deliverSubject` / `deliverGroup` at startup. |
| Subject Partitioning | `numberOfPartitions() == 1` → `<subject>`; `numberOfPartitions() > 1` → `<subject>.partition.<0..P-1>` | Auto-created for both publishers (`resolvePartitionForKey`) and durable/non-durable consumers; uncovered partition/DLQ subjects are auto-merged. |

### Shared Exception Handling & Failure Classification (`Cvp*Exception`)

| Exception | Extends | Shared Contract & NATS.io Runtime Behavior |
| --- | --- | --- |
| `CvpEventBusException` | `RuntimeException` | Infrastructure/broker failures (provisioning, sync/async durable publish errors, distributed idempotency store I/O). On durable/non-durable store I/O errors, escapes to worker loop with backoff and leaves messages unacked for `ackWait` redelivery. |
| `CvpInvalidEventHandlerException` | `CvpEventBusException` | Fail-fast startup validation errors (invalid method overrides, bounds, or wrong broker customizer type). Aborts Spring `SmartLifecycle` startup before any worker starts. |
| `CvpRetryableEventException` | `CvpEventBusException` | Transient processing failure carrying optional `Duration retryDelay`. Durable JetStream honors `nakWithDelay(delay)` up to `maxDeliver`, then DLQ + `term()`. Non-durable Core NATS logs and drops (`retryDelay` ignored). Idempotency stays `"0"`. |
| `CvpNonRetryableEventException` | `CvpEventBusException` | Permanent business/poison-pill failure. Durable JetStream bypasses `maxDeliver`, routes the entire pending batch straight to `<subject>.dlq`, and calls `term()`. Non-durable Core NATS logs and drops. Idempotency stays `"0"`. |
| `CvpEventSerializationException` | `CvpNonRetryableEventException` | Encode/decode failure treated as non-retryable across all brokers. On NATS.io durable consumers, pre-handler decode failures are isolated per message; throwing inside `handle(...)` / `handleRaw(...)` affects the entire pending batch. Idempotency stays `"0"`. |

## Key Architectural Decisions & Trade-Offs

### ADR-001: Declarative Handler & Stream Initializer Interfaces Over Imperative Wiring
**Category:** API & Boundaries
**Status:** Accepted
**Chosen Approach:** Applications declare Spring beans implementing `CvpEventHandler` and `CvpEventBusDurableStreamInitializer`, overriding only the behavioral knobs they care about, while `CvpEventBusV2Lifecycle` orchestrates stream creation, contract validation, threading, and shutdown.
**Why:** Eliminates repetitive JetStream management, subscription loop, heartbeat, and shutdown boilerplate across microservices so engineers focus solely on business logic inside `handle(...)` or `handleRaw(...)`.
**Alternatives Considered:** Imperative registration via builder registries or annotation-scanned `@EventListener` methods were rejected because interface overrides are refactor-safe, statically typed, easy to unit test without Spring context bootstrapping, and enforce compile-time contracts.

### ADR-002: Pure Java 21 API Layer With Broker-Typed Customizer Contracts
**Category:** API & Boundaries
**Status:** Accepted
**Chosen Approach:** Keep `CvpEventBusHandlerConfigCustomizer`, `CvpEventBusStreamConfigCustomizer`, `CvpEventBusDurableStreamInitializer`, and `CvpEventBusStreamInitializerManager` in `com.convpack.eventbus.v2.api` with zero Spring, Jackson, Protobuf, or `jnats` imports; place NATS wrappers (`CvpNatsHandlerConfigCustomizer`, `CvpNatsStreamConfigCustomizer`) in `broker.nats`.
**Why:** Preserves strict broker agnosticism and lets future Kafka or RabbitMQ modules plug in `CvpKafkaHandlerConfigCustomizer` and `CvpKafkaTopicInitializerManager` using the exact same validation and two-phase startup lifecycle.
**Alternatives Considered:** Putting NATS-specific configuration methods directly onto `CvpEventHandler` was rejected because it would couple every domain service and future broker implementation to `io.nats:jnats` types.

### ADR-003: Full jnats Wrapper Customizers With Fail-Fast Invariant Validation
**Category:** NATS & Customizers
**Status:** Accepted
**Chosen Approach:** Wrap every official `jnats 2.27` `ConsumerConfiguration.Builder` and `StreamConfiguration.Builder` option as nullable fields on Lombok `@Builder(toBuilder = true)` classes (`CvpNatsHandlerConfigCustomizer`, `CvpNatsStreamConfigCustomizer`), plus a `default void validate()` hook and a low-level native escape hatch.
**Why:** Grants teams 100% access to native JetStream features (backoff arrays, replicas, inactive thresholds, compression, discard-new-per-subject, mirrors/sources, priority groups, pause-until) while keeping configs immutable, inspectable, unit-testable, and guarded against breaking `AckPolicy.Explicit`.
**Alternatives Considered:** Exposing only a raw `Consumer<ConsumerConfiguration.Builder>` lambda was rejected as the primary API because lambdas cannot be inspected before execution and make accidental invariant violations harder to catch cleanly.

### ADR-004: Two-Phase Ordered Startup With Wildcard-Aware Stream Discovery & Auto-Merge
**Category:** NATS & Customizers
**Status:** Accepted
**Chosen Approach:** Execute `CvpNatsStreamInitializerManager` in Phase 1 before any `EventConsumerManager` starts in Phase 2. When durable consumers subsequently bind, auto-discover any existing stream already owning the handler's subject and merge only genuinely uncovered partition (`<subject>.partition.<0..P-1>`) or DLQ (`<subject>.dlq`) subjects via `NatsSubjectMapper.isCoveredBy(...)`.
**Why:** Guarantees custom stream policies (storage, retention, replicas, compression) declared in stream initializers are honored first, prevents JetStream `subjects overlap` (error 10065) when streams use wildcards like `cvp.orders.>`, and preserves zero-friction partition/DLQ auto-wiring.
**Alternatives Considered:** Running stream initializers lazily inside consumer startup was rejected because handlers would race to create default streams before custom retention/replica policies were applied.

### ADR-005: Immutable Stream Field Protection During Auto-Update
**Category:** NATS & Customizers
**Status:** Accepted
**Chosen Approach:** When `CvpEventBusDurableStreamInitializer#autoUpdate()` is `true` and the target stream already exists, `CvpNatsStreamConfigCustomizer#toUpdatedStreamConfiguration` seeds from `StreamConfiguration.builder(existing)`, merges subjects safely, and ignores broker-immutable field changes (`StorageType`, `RetentionPolicy`, `firstSequence`) with a clear warning log.
**Why:** NATS JetStream rejects `updateStream` calls that attempt to mutate storage type or retention policy in place; preserving existing immutable fields ensures rolling microservice deployments never crash on restart.
**Alternatives Considered:** Dropping and recreating the stream on immutable drift was rejected because it would cause catastrophic message loss in production.

### ADR-006: Two-Phase `"0"` → `"1"` Idempotency With Pluggable Storage Precedence
**Category:** Reliability & Data
**Status:** Accepted
**Chosen Approach:** Record `"0"` (in-progress) before handler execution and promote to `"1"` (processed) only for events returned as succeeded before sending broker ACK; treat both `null` and `"0"` as eligible to process. Resolve store precedence as `CvpEventBusIdempotencyCustomStore` > configured `NATS_KV` / `REDIS` > default `InMemoryIdempotencyStore`.
**Why:** Distinguishing in-progress (`"0"`) from completed (`"1"`) prevents stuck locks after pod crashes while paving the way for future observability of in-flight/abandoned events, and allows zero-setup local dev with seamless production upgrade to NATS KV, Redis, or custom DB stores.
**Alternatives Considered:** Single-phase "mark before process" locks risk permanent false-positive deduplication if a worker crashes mid-batch; "mark after ACK" leaves a duplicate window if the pod dies between ACK and store write.

### ADR-007: User-Finalized Batch Ack/Nak & Registered `maxDeliver=3` → DLQ Routing
**Category:** Reliability & Data
**Status:** Accepted
**Chosen Approach:** Let `handle(...)` / `handleRaw(...)` return `null` (ACK all), `List.of()` (NAK all for strict ordering), or a subset (partial ACK/NAK), paired with the shared `Cvp*Exception` hierarchy (`CvpRetryableEventException` with optional `retryDelay`, `CvpNonRetryableEventException`, and subclass `CvpEventSerializationException`). Track broker `deliveredCount` against `maxDeliver` (default `3`), publish exhausted/poison messages to `<subject>.dlq` after stripping `Nats-Msg-Id`, and call `term()`.
**Why:** Strict-order workflows and high-throughput partial-success workflows have fundamentally different failure semantics; delegating final ack selection to the return list keeps business code concise, typed `Cvp*Exception` classes standardize retry vs. poison-pill intent across all brokers, and stripping `Nats-Msg-Id` avoids silent JetStream deduplication of DLQ messages.
**Alternatives Considered:** Exception-only retry control was rejected because throwing an exception cannot express partial batch success without awkward wrapper objects (and throwing inside a batch handler affects all pending items in the batch).

### ADR-008: Typed `CvpEventBusSubject` Registry, Root `./proto` Codegen & Docs-as-Source-of-Truth
**Category:** Tooling & Docs
**Status:** Accepted
**Chosen Approach:** Enforce validated `CvpEventBusSubject` tokens (package-private constructor, factory methods on `CvpEventBusSubjects`), compile `.proto` contracts from repository-root `./proto/` at build time via `cvp-proto`, and parse Markdown architecture/ADR/sequence docs dynamically inside the CVP EventBus Explorer backend.
**Why:** Eliminates raw string subject typos across publishers/consumers, centralizes Protobuf schemas for polyglot tooling at repo root, and ensures repository documentation and the live web Explorer never drift out of sync.
**Alternatives Considered:** Storing `.proto` files inside `src/main/resources` and duplicating architecture prose in frontend React components was rejected due to cross-language friction and documentation drift.
