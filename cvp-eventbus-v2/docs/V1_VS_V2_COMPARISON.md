# `cvp-eventbus` (v1) vs. `cvp-eventbus-v2` — Technical Comparison Report

An objective, codebase-verified reference comparing **`cvp-eventbus` (v1)** (`com.convpack.eventbus`) and **`cvp-eventbus-v2` (v2)** (`com.convpack.eventbus.v2`) across architecture, abstraction, module organization, developer UX, operational reliability, configuration, and broker support. Use this report to decide which version best fits your microservice.

> **Status & Scope Note:** Both versions live side by side in the repository (`cvp-eventbus/` and `cvp-eventbus-v2/`) and target **Java 21**, **CloudEvents v1.0**, **Jackson 3**, **Protobuf 4** (via `cvp-proto`), and **Spring Boot**. This report documents exact implementation differences without modifying `cvp-eventbus` (v1).

---

## 1. Executive Summary & Quick Decision Guide

| If your team needs… | Recommended | Why |
| --- | --- | --- |
| High-throughput **batch consumption**, partial ACK/NAK, or strict-order whole-batch retry | **v2** | Native `List<CloudEvent>` / `List<RawEvent>` batch API with user-finalized return semantics |
| Built-in **idempotency deduplication** (`InMemory`, `NATS_KV`, `Redis`, or custom DB store) | **v2** | Integrated two-phase `"0" → "1"` deduplication before handler execution and ACK |
| Deterministic **subject partitioning** (`<subject>.partition.<0..P-1>`) | **v2** | Built-in `CvpEventBusSubjects.resolvePartitionForKey` and `publishDurablePartitioned` |
| Automatic **heartbeat (`inProgress`)**, **max-deliver → DLQ**, and **self-healing consumer regeneration** | **v2** | Handled automatically inside `NatsDurableEventConsumerManager` |
| **Non-CloudEvents raw binary** streams (`byte[]` + `eventId`) | **v2** | First-class `RawEvent` mode via `useCloudEvent() == false` |
| Declarative **JetStream stream provisioning** with full `jnats 2.27` builder access | **v2** | Two-phase `CvpEventBusDurableStreamInitializer` + wildcard-aware auto-merge |
| **Fail-fast startup validation** of handler contracts and customizers | **v2** | `HandlerContractValidator` throws `CvpInvalidEventHandlerException` on mismatch |
| **Single-event push/pull ergonomics** with automatic typed payload deserialization (`T`) | **v1** | `TypedCvpEventHandler<T>` and `DurableTypedCvpEventHandler<T>` inject `(event, payload)` |
| **Imperative per-message `AckContext`** (`ack()`, `nack(delay)`, `inProgress()`, `term()`) | **v1** | Direct fine-grained control inside the handler method body |
| **In-JVM `CONSOLE` event bus** for local dev without running NATS | **v1** | Ships `ConsoleEventBus` with local pub/sub and structured SLF4J logging |
| Existing **Kafka preview config/mapper** classes (`KafkaHandlerConfig`, `KafkaSubjectMapper`) | **v1** | v1 includes preview config classes (no Kafka consumer container yet); v2 reserves `CvpBrokerType.KAFKA` cleanly |

**Short Verdict:**
- Choose **`cvp-eventbus-v2`** for **new production NATS.io / JetStream services** — especially when batch throughput, idempotency, partitioning, DLQ enforcement, heartbeats, self-healing, or raw binary payloads matter.
- Choose **`cvp-eventbus` (v1)** if you want **single-event typed handlers**, imperative **`AckContext`** control, or an **in-JVM `CONSOLE` bus** for broker-free local smoke testing.

---

## 2. Architecture Comparison

| Dimension | `cvp-eventbus` (v1) | `cvp-eventbus-v2` (v2) |
| --- | --- | --- |
| **Primary Design Style** | Classic single-event dispatcher + broker container | Declarative batch consumer + specialized manager lifecycle |
| **Consumer Runtime Split** | Single `NatsEventConsumerContainer` handling both Core NATS and JetStream consumers | Split into `NatsDurableEventConsumerManager` (JetStream Pull) and `NatsNonDurableEventConsumerManager` (Core NATS micro-batch) |
| **Concurrency Model** | `Semaphore`-bounded Java 21 Virtual Threads per message | Concurrent Virtual Thread worker loops per `(instance, partition)` sharing a durable group or Core queue group |
| **Startup Orchestration** | Auto-config discovers handlers and provisions streams inline inside `startDurableConsumer` | Two-phase `CvpEventBusV2Lifecycle`: **Phase 1** runs `CvpNatsStreamInitializerManager`; **Phase 2** validates contracts & starts `EventConsumerManager`s |
| **Startup Contract Validation** | Runtime check when applying customizer (throws `EventBusException`) | Dedicated `HandlerContractValidator` checks `handle` / `handleRaw` override, broker match, and `customizer.validate()` (throws `CvpInvalidEventHandlerException`) |
| **Dispatch Pipeline** | `EventHandlerDispatcher` resolves raw vs. typed handler, deserializes `T`, and invokes callback | Direct batch dispatch inside consumer manager; user calls `EventSerializer#deserializeData` when decoding payloads |
| **CloudEvents vs. Raw** | CloudEvents v1.0 only | CloudEvents v1.0 (`BINARY` / `STRUCTURED`) **plus** zero-envelope `RawEvent` mode (`x-cvp-event-id` header) |
| **Wildcard Stream Merging** | Simple `Set` union of `resolvedDestination` + `dlqDestination` | Wildcard-aware discovery of existing streams covering handler subjects, appending only uncovered `.partition.<index>` / `.dlq` subjects |

---

## 3. Abstraction & API Surface Comparison

### 3.1 Handler Contracts (Biggest Programming-Model Shift)

- **v1 (`CvpEventBusHandler` hierarchy — 4 specialized interfaces):**
  - `CvpEventHandler`: `void handle(CloudEvent event)` (fire-and-forget)
  - `DurableCvpEventHandler`: `void handle(CloudEvent event, AckContext ack)` (durable)
  - `TypedCvpEventHandler<T>`: `void handle(CloudEvent event, T payload)` (auto-deserialized fire-and-forget)
  - `DurableTypedCvpEventHandler<T>`: `void handle(CloudEvent event, T payload, AckContext ack)` (auto-deserialized durable)
  - **Ack semantics:** Imperative via `AckContext` (`ack()`, `nack()`, `nack(Duration)`, `inProgress()`, `term(reason)`). If the handler returns normally without calling a terminal method, v1 automatically calls `ack.ack()`.

- **v2 (Single unified `CvpEventHandler` interface):**
  - One declarative interface with default methods (`isDurable()`, `useCloudEvent()`, `numberOfInstances()`, `batchSize()`, `consumeDelay()`, `numberOfPartitions()`, `maxDeliver()`, `useIdempotencyStore()`, `idempotencyTtl()`, `configCustomizer()`, `extraConfig()`).
  - Implements **either** `List<CloudEvent> handle(List<CloudEvent> events)` **or** `List<RawEvent> handleRaw(List<RawEvent> events)`.
  - **Ack semantics:** User-finalized **return value**:
    - `return null` → ACK entire batch
    - `return List.of()` → NAK entire batch (strict-order whole-batch retry)
    - `return subset` → ACK returned items, NAK omitted items
  - **Trade-off:** No built-in `TypedCvpEventHandler<T>` — developers deserialize payloads inside the batch loop with `EventSerializer#deserializeData`, gaining full per-item try/catch and partial-ACK flexibility.

### 3.2 Side-by-Side Handler Code

**v1 — Single-Event Typed Durable Handler:**

```java
@Component
public class OrderCreatedHandlerV1 implements DurableTypedCvpEventHandler<OrderCreatedEvent> {

    @Override public CvpEventHandlerDefinition.HandlerType getHandlerType() { return HandlerType.NATS; }
    @Override public CvpEventBusSubject getSubject() { return () -> "cvp.orders.created"; }
    @Override public Class<OrderCreatedEvent> payloadType() { return OrderCreatedEvent.class; }

    @Override
    public CvpHandlerConfigCustomizer<?> getConfigCustomizer() {
        return NatsHandlerConfigCustomizer.builder()
                .streamName("CVP_ORDERS")
                .durableName("order-worker")
                .build();
    }

    @Override
    public void handle(CloudEvent event, OrderCreatedEvent payload, AckContext ack) {
        if (isLongRunning(payload)) {
            ack.inProgress();
        }
        process(payload);
        ack.ack(); // optional — v1 auto-acks on normal return
    }
}
```

**v2 — Declarative Batch Durable Handler with Idempotency & Partitioning:**

```java
@Component
public class OrderCreatedHandlerV2 implements CvpEventHandler {

    private final EventSerializer serializer;

    public OrderCreatedHandlerV2(EventSerializer serializer) {
        this.serializer = serializer;
    }

    @Override public CvpBrokerType handlerType() { return CvpBrokerType.NATS; }
    @Override public CvpEventBusSubject subject() { return CvpEventBusSubjects.from("cvp.orders.created"); }
    @Override public boolean isDurable() { return true; }
    @Override public int batchSize() { return 20; }
    @Override public int numberOfPartitions() { return 3; }
    @Override public boolean useIdempotencyStore() { return true; }

    @Override
    public List<CloudEvent> handle(List<CloudEvent> events) {
        List<CloudEvent> acked = new ArrayList<>();
        for (CloudEvent event : events) {
            OrderCreatedEvent payload = serializer.deserializeData(event, OrderCreatedEvent.class);
            if (process(payload)) {
                acked.add(event);
            }
        }
        return acked; // ACK returned items, NAK omitted items
    }
}
```

### 3.3 Subjects, Publishers, Customizers & Exceptions

| Contract | `cvp-eventbus` (v1) | `cvp-eventbus-v2` (v2) |
| --- | --- | --- |
| **Subject Type** | `@FunctionalInterface CvpEventBusSubject` (open to lambdas, enums, `SimpleEventBusSubject`) | Package-private constructor — **must** use `CvpEventBusSubjects` (`from`, `buildFrom`, `partitionOf`, `resolvePartitionForKey`, `dlqOf`) + `CvpEventBusSubjectPrefix` |
| **Publisher API** | `CvpEventPublisher` — 8 CloudEvent methods (`publish`, `publishDurable`, async overloads) | `CvpEventPublisher` — 8 CloudEvent methods **+ 4 `RawEvent` methods + 4 partitioned helpers** (`publishPartitioned`, `publishDurablePartitioned`, `publishRawDurablePartitioned`) |
| **Factory** | `CloudEventFactory` (injectable `Supplier<String> idGenerator` and `Clock`; default random UUID) | `CvpCloudEventFactory` (same core defaults plus `CvpContentMode` integration) |
| **Handler Customizer** | `CvpHandlerConfigCustomizer<? extends HandlerConfig>` (`NatsHandlerConfigCustomizer`, `KafkaHandlerConfigCustomizer`, `ConsoleHandlerConfigCustomizer`) | `CvpEventBusHandlerConfigCustomizer` with `brokerType()` check & `validate()` (`CvpNatsHandlerConfigCustomizer` wrapping full `jnats 2.27` options) |
| **Stream Customizer** | None (auto-provision uses stream name, subjects, and default `StorageType`) | `CvpEventBusDurableStreamInitializer` + `CvpEventBusStreamConfigCustomizer` (`CvpNatsStreamConfigCustomizer`) |
| **Exception Hierarchy** | 4 unprefixed classes: `EventBusException`, `EventSerializationException`, `NonRetryableEventException`, `RetryableEventException` | 5 `Cvp`-prefixed classes: `CvpEventBusException`, `CvpEventSerializationException`, `CvpInvalidEventHandlerException`, `CvpNonRetryableEventException`, `CvpRetryableEventException` |
| **Startup Error Exception** | Reuses `EventBusException` | Dedicated `CvpInvalidEventHandlerException` |

---

## 4. Package & Module Organization

| Aspect | `cvp-eventbus` (v1) | `cvp-eventbus-v2` (v2) |
| --- | --- | --- |
| **Root Package** | `com.convpack.eventbus` | `com.convpack.eventbus.v2` |
| **Main / Test Java Files** | 42 main / 5 test | 45 main / 8 test |
| **`api` / `api.exception`** | Yes (4 exceptions, 4 handler interfaces, `AckContext`) | Yes (5 `Cvp*` exceptions, unified `CvpEventHandler`, `RawEvent`, stream initializer API) |
| **`autoconfigure`** | Yes (`EventBusProperties`) | Yes (`EventBusV2Properties`, idempotency & manager auto-config) |
| **`dispatch`** | Yes (`EventHandlerDispatcher`) | Removed (batch dispatch lives cleanly in broker managers) |
| **`idempotency`** | Not present | **New dedicated package** (`InMemory`, `NatsKv`, `Redis`, `CvpEventBusIdempotencyCustomStore`) |
| **`validation`** | Not present | **New dedicated package** (`HandlerContractValidator`) |
| **`observability`** | Yes (`EventMdcContext`) | Yes (`EventMdcContext`) |
| **`serializer`** | Yes (JSON Jackson 3 + Protobuf 4) | Yes (JSON Jackson 3 + Protobuf 4) |
| **`broker.console`** | Yes (4 classes incl. `ConsoleEventBus`) | Removed |
| **`broker.kafka`** | Preview config/mapper only (3 classes, **no** consumer container) | Removed (`CvpBrokerType.KAFKA` reserved cleanly for future module) |
| **`broker.nats`** | 7 classes (single `NatsEventConsumerContainer`, `NatsAckContext`) | 10 classes (durable + non-durable managers, `BatchAckDecision`, stream initializer manager, customizers) |

---

## 5. Developer UX, Configuration & Dependencies

### 5.1 `application.yaml` Differences

| Property | `cvp-eventbus` (v1) | `cvp-eventbus-v2` (v2) |
| --- | --- | --- |
| `cvp.eventbus.enabled` | Yes (default `true`) | Yes (default `true`) |
| `cvp.eventbus.default-broker` | Yes (default `NATS`) | Removed |
| `cvp.eventbus.console.enabled` | Yes (default `true`) | Removed |
| CloudEvents content mode | `cvp.eventbus.cloudevents.content-mode` (`BINARY`) | **`cvp.eventbus.cloudevents.cvp-content-mode`** (`BINARY`) |
| `cvp.eventbus.idempotency.*` | Not present | **Added:** `type` (`IN_MEMORY` / `NATS_KV` / `REDIS`), `default-ttl` (`24h`), `nats-kv-bucket`, `redis-key-prefix` |
| `cvp.eventbus.nats.*` runtime tuning | Connection + `default-stream-storage-type` + `shutdown-drain-timeout` | **Adds:** `ack-wait` (`30s`), `nak-delay` (`2s`), `fetch-timeout` (`500ms`), `batch-window` (`50ms`), `heartbeat-interval` (`10s`), `consumer-regen-backoff` (`500ms`) |

### 5.2 Maven Dependencies (`pom.xml`)

| Dependency | v1 | v2 |
| --- | --- | --- |
| `com.convpack:cvp-proto` | Required | Required |
| CloudEvents v1.0 (`api`, `core`, `json-jackson3`, `protobuf`) | Required | Required |
| `io.nats:jnats` | Required | Required (Core + JetStream + Key-Value) |
| `spring-boot-autoconfigure`, `spring-boot-validation`, `slf4j-api`, `lombok` | Yes | Yes |
| `com.fasterxml.uuid:java-uuid-generator` | **Optional** (not in v2) | Removed |
| `org.springframework.boot:spring-boot-starter-data-redis` | Not present | **Optional** (`@ConditionalOnClass` for `RedisIdempotencyStore`) |

### 5.3 Boilerplate & Ergonomics

- **Minimal handler code:** v1 requires a `CvpHandlerConfigCustomizer` even for default NATS handlers (`resolveNatsConfig` rejects `null`). v2 treats `configCustomizer()` as optional (`null` uses conventions).
- **Typed deserialization convenience:** v1 is slightly shorter for simple single-message CRUD consumers because `TypedCvpEventHandler<T>` deserializes `T` automatically.
- **Safety against silent misconfiguration:** v2 catches invalid `handle` / `handleRaw` overrides, wrong broker customizers, and invalid `jnats` settings immediately at startup with `CvpInvalidEventHandlerException`.
- **Note on IDE/prefix clarity:** All v2 exceptions start with `Cvp`, making them instantly distinguishable in stack traces, catch blocks, and IDE autocomplete.

---

## 6. Reliability, Operations & Broker Support

| Capability | `cvp-eventbus` (v1) | `cvp-eventbus-v2` (v2) |
| --- | --- | --- |
| **Ack / Nak Granularity** | Per-message via `AckContext` (auto-ack on normal return) | Per-batch return value (`null` = ACK all, `List.of()` = NAK all, subset = partial ACK/NAK) |
| **Automatic `inProgress()` Heartbeats** | Manual (caller invokes `ack.inProgress()`) | Automatic scheduler at `heartbeat-interval` (default `10s`) while batch is executing |
| **Max Deliveries → DLQ** | Poison pills (`NonRetryableEventException`) route to DLQ and `term()`. Transient retries do **not** run automatic `maxDeliver` → DLQ publishing inside `NatsEventConsumerContainer`. | Poison pills **and** exhausted `maxDeliver` (default `3`) automatically publish to `<subject>.dlq` with `cvp-dlq-reason`, `cvp-dlq-original-subject`, and `cvp-dlq-delivery-count` headers, then `term()`. |
| **Poison-Pill Decode Isolation** | Handled per message (routes raw bytes to DLQ and calls `term()`) | Pre-handler decode failure isolates only the corrupt message so valid siblings in the batch still execute |
| **Two-Phase Idempotency** | Not built-in (implement manually) | Built-in `"0"` (in-progress) → `"1"` (processed) with `InMemory`, `NatsKv`, `Redis`, or custom store |
| **Self-Healing Consumer Regeneration** | Relies on `jnats` internal reconnect only | Dedicated regeneration loop with `consumer-regen-backoff` (default `500ms`) for both durable and non-durable consumers |
| **Core NATS Queue Group** | Optional manual configuration | Automatic shared load-balancing queue group whenever `numberOfInstances() > 1` |
| **Graceful Shutdown Drain** | Stops dispatchers, awaits `inFlight` up to `shutdownDrainTimeout`, closes consumers & executor | Cancels pull loops, awaits in-flight batches, stops heartbeat schedulers, drains up to `shutdownDrainTimeout` |
| **NATS.io Adapter** | Implemented (Core + JetStream Pull) | Implemented (Core micro-batch + JetStream Pull + KV + full `jnats 2.27` builders) |
| **Console In-JVM Adapter** | **Implemented** (`ConsoleEventBus`) | Removed |
| **Kafka Adapter** | Preview config/mapper classes only (no consumer runtime) | Planned placeholder (`CvpBrokerType.KAFKA`) |
| **RabbitMQ Adapter** | Not present | Planned placeholder (`CvpBrokerType.RABBITMQ`) |

---

## 7. Known Trade-Offs to Keep in Mind

1. **v2's batch API requires explicit deserialization:** Unlike v1's `TypedCvpEventHandler<T>`, v2 handlers call `EventSerializer#deserializeData(event, MyType.class)` inside `handle(List<CloudEvent>)`. In return, you get partial-batch ACK/NAK and per-message error handling without aborting sibling messages.
2. **v2 throws `CvpNonRetryableEventException` at batch scope if uncaught inside `handle()`:** Catch bad individual items inside the loop and omit them (or handle them explicitly) if you do not want the remaining pending batch terminated to the DLQ.
3. **v2 has no built-in `CONSOLE` broker:** Local smoke testing without NATS requires either a Testcontainers NATS server (`nats:2.10-alpine -js`), mocked `CvpEventPublisher`, or choosing v1.
4. **v2 config key rename:** Migrating from v1 requires changing `cvp.eventbus.cloudevents.content-mode` to `cvp.eventbus.cloudevents.cvp-content-mode`.
5. **Broker support reality:** Today, **NATS.io** is the only fully implemented external broker runtime in both v1 and v2. v2 intentionally keeps `CvpBrokerType.KAFKA` and `CvpBrokerType.RABBITMQ` as clean future placeholders without carrying partial preview classes.

---

## 8. Migration Checklist (`v1` → `v2`)

1. Swap Maven dependency from `com.convpack:cvp-eventbus` to `com.convpack:cvp-eventbus-v2` (add `spring-boot-starter-data-redis` only if using `type: REDIS`).
2. Update package imports from `com.convpack.eventbus.*` to `com.convpack.eventbus.v2.*`.
3. Rename exception catches/throws to `Cvp`-prefixed classes (`CvpEventBusException`, `CvpEventSerializationException`, `CvpNonRetryableEventException`, `CvpRetryableEventException`) and handle startup `CvpInvalidEventHandlerException`.
4. Update `application.yaml`:
   - Rename `cvp.eventbus.cloudevents.content-mode` → `cvp.eventbus.cloudevents.cvp-content-mode`.
   - Remove `cvp.eventbus.default-broker` and `cvp.eventbus.console.enabled`.
   - Optionally configure `cvp.eventbus.idempotency.*` and `cvp.eventbus.nats.*` consumer tuning (`ack-wait`, `nak-delay`, `heartbeat-interval`, etc.).
5. Replace functional/custom `CvpEventBusSubject` lambdas with `CvpEventBusSubjects.from(...)` or `CvpEventBusSubjects.buildFrom(...)`.
6. Convert handlers (`CvpEventHandler`, `DurableCvpEventHandler`, `TypedCvpEventHandler<T>`, `DurableTypedCvpEventHandler<T>`) to the unified `CvpEventHandler`:
   - Implement `handle(List<CloudEvent>)` (or `handleRaw(List<RawEvent>)` with `useCloudEvent() == false`).
   - Replace `AckContext` calls with return values (`null`, `List.of()`, or subset list).
   - Deserialize payloads via `EventSerializer#deserializeData` when using CloudEvents.
7. Move JetStream stream configuration into Spring `@Component` beans implementing `CvpEventBusDurableStreamInitializer` + `CvpNatsStreamConfigCustomizer` (optional but recommended for production).
8. Replace `NatsHandlerConfigCustomizer` with `CvpNatsHandlerConfigCustomizer` if you customize consumer settings (or return `null` to accept defaults).
9. If your service relied on `ConsoleEventBus` for local runs, switch local/integration tests to NATS with `-js` (e.g., Testcontainers).
10. Re-verify tests with a real NATS JetStream broker (`-js`): happy path, retry/delay, partial ACK, `maxDeliver` → DLQ, idempotency skip, and graceful shutdown.

---

## 9. Related Documentation

- [Developer Integration Guide (`v2`)](./INTEGRATION_GUIDE.md)
- [Architecture, Data Strategy & ADRs (`v2`)](./ARCHITECTURE_AND_DECISIONS.md)
- [Sequence Flow Diagrams (`v2`)](./sequence-flows/README.md)
- [Legacy `cvp-eventbus` (v1) Architecture & ADRs](../../cvp-eventbus/docs/ARCHITECTURE_AND_DECISIONS.md)
