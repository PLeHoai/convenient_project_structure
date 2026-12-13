# `cvp-eventbus-v2` — Declarative CloudEvents v1.0 & Raw EventBus (NATS.io)

`cvp-eventbus-v2` provides a zero-boilerplate, declarative Spring Boot event bus built on Java 21, CloudEvents v1.0, Jackson 3, `cvp-proto` (compiled at build time from repository-root `./proto`), and official NATS.io (`io.nats:jnats`).

---

## 1. Type-Safe Subjects (`CvpEventBusSubject`)

`CvpEventBusSubject` has a package-private constructor and can **only** be constructed through `CvpEventBusSubjects`:

```java
public enum OrderPrefix implements CvpEventBusSubjectPrefix {
    ORDERS("cvp.orders");

    private final String prefix;
    OrderPrefix(String prefix) { this.prefix = prefix; }

    @Override
    public String prefix() { return prefix; }
}

// Composed from a domain prefix + parts -> "cvp.orders.created"
CvpEventBusSubject ORDER_CREATED = CvpEventBusSubjects.buildFrom(
        OrderPrefix.ORDERS,
        CvpEventBusSubjects.from("created")
);

// Custom subject directly from a validated string -> "cvp.audit.events"
CvpEventBusSubject AUDIT_EVENTS = CvpEventBusSubjects.from("cvp.audit.events");
```

---

## 2. Implementing a Declarative Consumer (`CvpEventHandler`)

Implement `CvpEventHandler` as a Spring `@Component` and override only what you need:

```java
@Component
public class OrderCreatedHandler implements CvpEventHandler {

    @Override
    public CvpBrokerType handlerType() {
        return CvpBrokerType.NATS;
    }

    @Override
    public CvpEventBusSubject subject() {
        return ORDER_CREATED;
    }

    @Override
    public boolean isDurable() {
        return true;
    }

    @Override
    public int numberOfInstances() {
        return 4; // 4 concurrent Virtual Thread workers per partition
    }

    @Override
    public int numberOfPartitions() {
        // Automatically binds consumers to:
        //   cvp.orders.created.partition.0
        //   cvp.orders.created.partition.1
        //   cvp.orders.created.partition.2
        return 3;
    }

    @Override
    public int batchSize() {
        return 20;
    }

    @Override
    public Duration consumeDelay() {
        return Duration.ofMillis(50);
    }

    @Override
    public boolean useIdempotencyStore() {
        return true; // Two-phase "0" (in-progress) -> "1" (processed) deduplication
    }

    @Override
    public List<CloudEvent> handle(List<CloudEvent> events) {
        List<CloudEvent> succeeded = new ArrayList<>();
        for (CloudEvent event : events) {
            if (processOrder(event)) {
                succeeded.add(event);
            }
        }
        // Return null -> ACK all
        // Return List.of() -> NAK entire batch (strict ordering)
        // Return subset -> ACK returned events, NAK omitted events
        return succeeded;
    }
}
```

### Raw Binary Mode (`useCloudEvent() == false`)

Override `useCloudEvent()` to return `false` and implement `handleRaw(List<RawEvent>)`:

```java
@Component
public class TelemetryRawHandler implements CvpEventHandler {

    @Override public CvpBrokerType handlerType() { return CvpBrokerType.NATS; }
    @Override public CvpEventBusSubject subject() { return CvpEventBusSubjects.from("cvp.telemetry.raw"); }
    @Override public boolean isDurable() { return true; }
    @Override public boolean useCloudEvent() { return false; }

    @Override
    public List<RawEvent> handleRaw(List<RawEvent> events) {
        // Each RawEvent exposes eventId() and data() (byte[])
        return null; // ACK entire batch
    }
}
```

> **Fail-Fast Validation:** If `useCloudEvent() == true` and `handle(List<CloudEvent>)` is not overridden—or `useCloudEvent() == false` and `handleRaw(List<RawEvent>)` is not overridden—startup fails immediately with `InvalidEventHandlerException`.

---

## 3. Automatic Partitioning Convention (`numberOfPartitions`)

- When `numberOfPartitions() == 1` (default), consumers bind directly to `<original_subject>`.
- When `numberOfPartitions() > 1`, consumers are automatically created for each partition index `0 .. N - 1` using the subject format:
  ```
  <original_subject>.partition.<index_of_partition>
  ```
- Publishers can route deterministically to the same partition using `CvpEventPublisher#publishDurablePartitioned(baseSubject, partitionKey, totalPartitions, ...)`.

---

## 4. User-Finalized Ack/Nak & Max Deliveries (`maxDeliver = 3` → DLQ)

| Handler Return / Exception | Durable Manager Action |
|---|---|
| `return null` | Marks all items `"1"` (if idempotency enabled) and **ACKs all** |
| `return List.of()` | **NAKs entire batch** (strict-order whole-batch redelivery) |
| `return subset` | Marks returned items `"1"` + **ACKs** them; **NAKs** omitted items |
| `RetryableEventException` / `RuntimeException` | **NAKs** entire pending batch |
| `NonRetryableEventException` / decode failure | Routes to `<subject>.dlq` and **TERMs** immediately |

Every `nak` respects the broker's registered `maxDeliver` (default `3`):
- Deliveries `1` and `2`: calls `nakWithDelay(nakDelay)` for broker redelivery.
- Delivery `3` (`deliveredCount >= maxDeliver`): publishes the message to `<original_subject>.dlq` with `cvp-dlq-reason`, `cvp-dlq-original-subject`, and `cvp-dlq-delivery-count` headers, and calls `term()`.

---

## 5. Two-Phase Idempotency (`"0"` → `"1"`)

When `useIdempotencyStore()` returns `true`:
1. Manager reads `CvpEventBusIdempotencyStore.get(scopedKey)`:
   - `"1"` → already processed; **skip handler** and immediately **ACK**.
   - absent (`null`) or `"0"` → eligible to process; manager writes `"0"` (in-progress) before calling `handle` / `handleRaw`.
2. After handler execution, only user-acknowledged events are promoted to `"1"` before calling broker `ack()`. Nakked/failed events remain `"0"` so redeliveries retry cleanly.
3. Built-in stores: `InMemoryIdempotencyStore` (default), `NatsKvIdempotencyStore` (`type: NATS_KV`), `RedisIdempotencyStore` (`type: REDIS`, optional Spring Data Redis). To supply your own database/cache backend, register a Spring bean implementing `CvpEventBusIdempotencyCustomStore`.

---

## 6. Handler Configuration Customizers (`CvpEventBusHandlerConfigCustomizer`)

Override `configCustomizer()` on any `CvpEventHandler` to tune native NATS JetStream `ConsumerConfiguration` and v2 pull-loop settings via `CvpNatsHandlerConfigCustomizer.builder()`:

```java
@Override
public CvpEventBusHandlerConfigCustomizer configCustomizer() {
    return CvpNatsHandlerConfigCustomizer.builder()
            .streamName("CVP_ORDERS")
            .durableName("order-billing-worker")
            .deliverPolicy(DeliverPolicy.All)
            .ackWait(Duration.ofSeconds(45))
            .maxDeliver(5)
            .maxAckPending(2000L)
            .backOff(List.of(Duration.ofSeconds(2), Duration.ofSeconds(10), Duration.ofSeconds(30)))
            .inactiveThreshold(Duration.ofHours(2))
            .numReplicas(3)
            .nakDelay(Duration.ofSeconds(3))
            .heartbeatInterval(Duration.ofSeconds(12))
            .build();
}
```

- `HandlerContractValidator` verifies `customizer.brokerType() == handler.handlerType()` and invokes `customizer.validate()` at startup.
- Durable pull consumers always enforce `AckPolicy.Explicit` and reject push-only `deliverSubject` / `deliverGroup` overrides.
- `extraConfig()` remains available as `Object` for future broker-specific experimental hooks.

---

## 7. Declarative Durable Stream Initializers (`CvpEventBusDurableStreamInitializer`)

Declare a Spring `@Component` implementing `CvpEventBusDurableStreamInitializer` with `CvpNatsStreamConfigCustomizer.builder()` to provision JetStream streams declaratively with zero `JetStreamManagement` boilerplate:

```java
@Component
public class OrdersStreamInitializer implements CvpEventBusDurableStreamInitializer {

    @Override
    public CvpBrokerType brokerType() {
        return CvpBrokerType.NATS;
    }

    @Override
    public String streamName() {
        return "CVP_ORDERS";
    }

    @Override
    public List<CvpEventBusSubject> subjects() {
        return List.of(CvpEventBusSubjects.from("cvp.orders.>"));
    }

    @Override
    public CvpEventBusStreamConfigCustomizer streamConfigCustomizer() {
        return CvpNatsStreamConfigCustomizer.builder()
                .description("Durable order lifecycle events")
                .storageType(StorageType.File)
                .retentionPolicy(RetentionPolicy.Limits)
                .discardPolicy(DiscardPolicy.Old)
                .maxAge(Duration.ofDays(7))
                .maxBytes(5L * 1024 * 1024 * 1024)
                .duplicateWindow(Duration.ofMinutes(2))
                .replicas(3)
                .compressionOption(CompressionOption.S2)
                .allowDirect(true)
                .build();
    }
}
```

- **Ordered Two-Phase Startup:** `CvpEventBusV2Lifecycle` runs `CvpNatsStreamInitializerManager` in **Phase 1** before starting any `EventConsumerManager` in **Phase 2**.
- **Wildcard-Aware Auto-Merge:** When consumers subsequently bind, `NatsDurableEventConsumerManager` auto-discovers any existing stream covering the handler's subject and safely appends only genuinely uncovered `.partition.<index>` or `.dlq` subjects (preserving immutable `StorageType` and avoiding JetStream subject-overlap errors).

---

## 8. Root `./proto` Compilation

All `.proto` schema definitions live in the repository-root `./proto/` directory and are automatically compiled into Java classes by `cvp-proto` during Maven's `generate-sources` / `compile` phase.

---

## 9. Architecture, Design Decisions & Sequence Flows

- [Architecture, Data Strategy & Key Decisions (ADRs)](./docs/ARCHITECTURE_AND_DECISIONS.md) — System architecture diagram, layered responsibilities, two-phase idempotency & ack/nak data strategy, and ADR-001 through ADR-008 trade-off rationale.
- [Sequence Flow Diagrams](./docs/sequence-flows/README.md) — Five end-to-end Mermaid sequence diagrams covering two-phase startup, outbound publishing, durable batch processing + DLQ, self-healing consumer regeneration, and graceful shutdown.

