# `cvp-eventbus-v2` Developer Integration Guide

A practical, end-to-end onboarding guide for integrating **`cvp-eventbus-v2`** into a Java 21 / Spring Boot microservice. Every class name, configuration property, default value, and behavior in this guide matches the exact implementation in `com.convpack:cvp-eventbus-v2`.

> **Broker-Agnostic Shared Core:** Core APIs and reliability contracts (`CvpEventHandler`, `CvpEventPublisher`, `RawEvent`, `CvpEventBusSubject` / `CvpEventBusSubjects`, `CvpCloudEventFactory`, `EventSerializer`, `CvpEventBusIdempotencyStore`, `CvpEventBusDurableStreamInitializer`, base customizer interfaces, and all five `Cvp*Exception` classes) are designed for **all** `CvpBrokerType` backends — **not only NATS.io**.

### Broker Tech Stack Coverage

| Layer / Broker (`CvpBrokerType`) | Status | Guide Sections |
| --- | --- | --- |
| **Shared Core (Broker-Agnostic)** | **Implemented** | Sections 4–6, 9 (contract & best practices), 10, 11 (MDC) |
| **NATS.io (`NATS`)** | **Implemented** | Sections 1–3, 7–9 (runtime behavior), 11–13 |
| **Apache Kafka (`KAFKA`)** | **Planned — Not yet implemented** | [Section 14 — Apache Kafka (Planned)](#14-apache-kafka-cvpbrokertypekafka--planned-not-yet-implemented) |
| **RabbitMQ (`RABBITMQ`)** | **Planned — Not yet implemented** | [Section 15 — RabbitMQ (CvpBrokerType.RABBITMQ) — Planned](#15-rabbitmq-cvpbrokertyperabbitmq--planned-not-yet-implemented) |

> **Choosing Between v1 and v2?** See the extended [`cvp-eventbus` (v1) vs. `cvp-eventbus-v2` Comparison Report](./V1_VS_V2_COMPARISON.md) for a side-by-side breakdown of architecture, abstractions, organization, developer UX, reliability trade-offs, and the v1 → v2 migration checklist.

---

## Table of Contents

1. [Prerequisites & Maven Dependencies](#1-prerequisites--maven-dependencies) *(NATS.io)*
2. [5-Minute Quick Start](#2-5-minute-quick-start) *(Shared + NATS.io)*
3. [Complete `application.yaml` Configuration Reference](#3-complete-applicationyaml-configuration-reference) *(Shared + NATS.io)*
4. [Type-Safe Subjects & Partitioning (`CvpEventBusSubjects`)](#4-type-safe-subjects--partitioning-cvpeventbussubjects) *(Shared — All Brokers)*
5. [Publishing Events (`CvpEventPublisher` & `CvpCloudEventFactory`)](#5-publishing-events-cvpeventpublisher--cvpcloudeventfactory) *(Shared — All Brokers)*
6. [Consuming Events (`CvpEventHandler`) & Common Recipes](#6-consuming-events-cvpeventhandler--common-recipes) *(Shared — All Brokers)*
7. [Tuning Consumers (`CvpNatsHandlerConfigCustomizer`)](#7-tuning-consumers-cvpnatshandlerconfigcustomizer) *(NATS.io)*
8. [Declarative Stream Provisioning (`CvpEventBusDurableStreamInitializer`)](#8-declarative-stream-provisioning-cvpeventbusdurablestreaminitializer) *(Shared interface + NATS.io)*
9. [Error Handling, `Cvp*Exception` Behavior, Batch Ack/Nak & DLQ](#9-error-handling-cvpexception-behavior-batch-acknak--dlq) *(Shared contract + NATS.io runtime)*
10. [Two-Phase Idempotency & Custom Store Integration](#10-two-phase-idempotency--custom-store-integration) *(Shared — All Brokers)*
11. [Observability (SLF4J MDC), Heartbeats, Self-Healing & Graceful Shutdown](#11-observability-slf4j-mdc-heartbeats-self-healing--graceful-shutdown) *(Shared + NATS.io)*
12. [Testing Your Integration (Unit + Testcontainers)](#12-testing-your-integration-unit--testcontainers) *(Shared + NATS.io)*
13. [Troubleshooting & Production Readiness Checklist](#13-troubleshooting--production-readiness-checklist) *(NATS.io)*
14. [Apache Kafka (`CvpBrokerType.KAFKA`) — Planned (Not Yet Implemented)](#14-apache-kafka-cvpbrokertypekafka--planned-not-yet-implemented) *(Future Update)*
15. [RabbitMQ (`CvpBrokerType.RABBITMQ`) — Planned (Not Yet Implemented)](#15-rabbitmq-cvpbrokertyperabbitmq--planned-not-yet-implemented) *(Future Update)*

---

## 1. Prerequisites & Maven Dependencies

### Runtime Requirements
- **Java 21+** (Virtual Threads are used for durable and non-durable consumer loops)
- **Spring Boot 4.1.1+** (auto-configured via `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`)
- **NATS Server 2.10+** with **JetStream enabled (`-js`)** for durable consumers and NATS KV idempotency

### Add the Maven Dependency

Add `com.convpack:cvp-eventbus-v2` to your service's `pom.xml`. It transitively brings `cvp-proto`, CloudEvents v1.0 (`cloudevents-api`, `cloudevents-core`, `cloudevents-json-jackson3`, `cloudevents-protobuf`), and official `io.nats:jnats`.

```xml
<dependencies>
    <!-- Core declarative EventBus v2 starter (NATS + CloudEvents v1.0 + Protobuf + Jackson 3) -->
    <dependency>
        <groupId>com.convpack</groupId>
        <artifactId>cvp-eventbus-v2</artifactId>
    </dependency>

    <!-- OPTIONAL: Only add if you set cvp.eventbus.idempotency.type=REDIS -->
    <!--
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-redis</artifactId>
    </dependency>
    -->
</dependencies>
```

### Protobuf Schema Workflow (`cvp-proto`)
Shared `.proto` files live in the repository root `./proto/` directory (for example, `proto/order_events.proto` generating `com.convpack.proto.event.OrderCreatedEvent`). Building the repository compiles all `.proto` schemas into `cvp-proto` automatically and caches Protobuf `Parser<?>` instances in `ProtoParserRegistry`.

### What Auto-Configuration Wires Automatically
When `cvp.eventbus.enabled=true` (the default) and `cvp.eventbus.nats.enabled=true` (the default), `CvpEventBusV2AutoConfiguration` automatically registers:
- `Connection` (`natsConnectionV2`) with reconnect listeners and `destroyMethod = "close"`
- `CompositeEventSerializer` (`@Primary`) chaining `ProtobufEventSerializer`, `JsonEventSerializer`, and any custom `EventSerializer` beans you define
- `CvpCloudEventFactory` populated with `cvp.eventbus.cloudevents.source`
- `CvpEventPublisher` (`NatsEventPublisher`)
- `CvpEventBusIdempotencyStore` (resolved in strict precedence: custom bean > `REDIS`/`NATS_KV` > `IN_MEMORY`)
- `CvpNatsStreamInitializerManager`, `NatsDurableEventConsumerManager`, and `NatsNonDurableEventConsumerManager`
- `CvpEventBusV2Lifecycle` (`SmartLifecycle` running Phase 1 stream initialization, then Phase 2 handler validation & consumer startup)

Every bean is annotated with `@ConditionalOnMissingBean`, so you can override any component (including `Connection`, `ObjectMapper`, `Clock`, or `CvpCloudEventFactory`) cleanly.

---

## 2. 5-Minute Quick Start

Follow these 4 steps to publish and durably consume your first event.

### Step 1 — Configure `application.yaml`

```yaml
cvp:
  eventbus:
    enabled: true
    cloudevents:
      source: urn:convpack:order-service
      cvp-content-mode: BINARY
    idempotency:
      type: NATS_KV
      default-ttl: 24h
      nats-kv-bucket: cvp_eventbus_idempotency
    nats:
      enabled: true
      servers:
        - nats://localhost:4222
      connection-name: order-service-eventbus-v2
      default-stream-storage-type: File
      ack-wait: 30s
      nak-delay: 2s
      heartbeat-interval: 10s
      shutdown-drain-timeout: 15s
```

### Step 2 — Define Type-Safe Subjects

Never scatter raw topic strings across your service. Define an enum implementing `CvpEventBusSubjectPrefix` and a central constants class using `CvpEventBusSubjects`:

```java
package com.convpack.order.events;

import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventBusSubjectPrefix;
import com.convpack.eventbus.v2.api.CvpEventBusSubjects;

public enum OrderSubjectPrefix implements CvpEventBusSubjectPrefix {
    ORDERS("cvp.orders");

    private final String prefix;

    OrderSubjectPrefix(String prefix) {
        this.prefix = prefix;
    }

    @Override
    public String prefix() {
        return prefix;
    }
}

public final class OrderSubjects {
    private OrderSubjects() {}

    // Canonical name: "cvp.orders.created"
    public static final CvpEventBusSubject ORDER_CREATED = CvpEventBusSubjects.buildFrom(
            OrderSubjectPrefix.ORDERS,
            CvpEventBusSubjects.from("created")
    );

    // Canonical name: "cvp.orders.>" (for stream initialization)
    public static final CvpEventBusSubject ALL_ORDERS = CvpEventBusSubjects.buildFrom(
            OrderSubjectPrefix.ORDERS,
            CvpEventBusSubjects.from(">")
    );
}
```

### Step 3 — Publish a Durable Event

Inject `CvpEventPublisher` into your domain service:

```java
package com.convpack.order.service;

import com.convpack.eventbus.v2.api.CvpEventPublisher;
import com.convpack.eventbus.v2.api.PublishResult;
import com.convpack.order.events.OrderSubjects;
import com.convpack.proto.event.OrderCreatedEvent;
import org.springframework.stereotype.Service;

@Service
public class OrderPublishingService {

    private final CvpEventPublisher publisher;

    public OrderPublishingService(CvpEventPublisher publisher) {
        this.publisher = publisher;
    }

    public PublishResult emitOrderCreated(OrderCreatedEvent payload) {
        // Automatically wraps payload into a CloudEvent v1.0 with UUID id, UTC time,
        // source=urn:convpack:order-service, datacontenttype=application/protobuf, and dataschema.
        return publisher.publishDurable(
                OrderSubjects.ORDER_CREATED,
                "com.convpack.order.created.v1",
                payload
        );
    }
}
```

### Step 4 — Consume Durably as a Spring `@Component`

Implement `CvpEventHandler` and inject `EventSerializer` (backed by `CompositeEventSerializer`) to deserialize payloads:

```java
package com.convpack.order.handler;

import com.convpack.eventbus.v2.api.CvpBrokerType;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventHandler;
import com.convpack.eventbus.v2.api.EventSerializer;
import com.convpack.order.events.OrderSubjects;
import com.convpack.proto.event.OrderCreatedEvent;
import io.cloudevents.CloudEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class OrderCreatedHandler implements CvpEventHandler {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedHandler.class);

    private final EventSerializer serializer;

    public OrderCreatedHandler(EventSerializer serializer) {
        this.serializer = serializer;
    }

    @Override
    public CvpBrokerType handlerType() {
        return CvpBrokerType.NATS;
    }

    @Override
    public CvpEventBusSubject subject() {
        return OrderSubjects.ORDER_CREATED;
    }

    @Override
    public boolean isDurable() {
        return true;
    }

    @Override
    public boolean useIdempotencyStore() {
        return true;
    }

    @Override
    public List<CloudEvent> handle(List<CloudEvent> events) {
        for (CloudEvent event : events) {
            OrderCreatedEvent order = serializer.deserializeData(event, OrderCreatedEvent.class);
            log.info("Processed order {} for customer {}", order.getOrderId(), order.getCustomerId());
        }
        return null; // Returning null ACKs every event in the batch
    }
}
```

That's it. On startup, `cvp-eventbus-v2` validates your handler, provisions or auto-merges the JetStream stream and durable pull consumer, enables `inProgress()` heartbeats, and begins pulling messages on Virtual Threads.

---

## 3. Complete `application.yaml` Configuration Reference

All properties are bound to `EventBusV2Properties` (`@Validated`) under prefix `cvp.eventbus`.

### 3.1 Root & CloudEvents Properties

| Property | Type | Default | Constraints | Description & Guidance |
|---|---|---|---|---|
| `cvp.eventbus.enabled` | `boolean` | `true` | — | Master switch for all `cvp-eventbus-v2` auto-configuration beans. Set `false` in unit/slice tests that do not need messaging. |
| `cvp.eventbus.cloudevents.source` | `URI` | `urn:convpack:application` | `@NotNull` | Default CloudEvents `source` URI stamped by `CvpCloudEventFactory`. **Always set per microservice** (e.g., `urn:convpack:order-service`). |
| `cvp.eventbus.cloudevents.cvp-content-mode` | `CvpContentMode` | `BINARY` | `@NotNull` | Wire encoding mode: `BINARY` (recommended default — `ce-*` NATS headers + raw payload bytes) or `STRUCTURED` (full envelope in message body as `application/cloudevents+json` or `application/cloudevents+protobuf`). |

> **Important Property Name Check:** The property is `cvp.eventbus.cloudevents.cvp-content-mode` (not `content-mode`). Both publishers and consumers respect this binding, and `NatsCloudEventCodec` automatically decodes either mode on inbound messages.

### 3.2 Idempotency Properties

| Property | Type | Default | Constraints | Description & Guidance |
|---|---|---|---|---|
| `cvp.eventbus.idempotency.type` | `IdempotencyStoreType` | `IN_MEMORY` | `@NotNull` | Built-in backend: `IN_MEMORY` (single-JVM / dev & tests), `NATS_KV` (recommended distributed default with zero extra infra), or `REDIS` (requires `spring-boot-starter-data-redis` + `StringRedisTemplate`). Ignored if a `CvpEventBusIdempotencyCustomStore` bean is present. |
| `cvp.eventbus.idempotency.default-ttl` | `Duration` | `24h` | `@NotNull` | Default expiration TTL for idempotency entries. Handlers can override per handler via `CvpEventHandler#idempotencyTtl()`. |
| `cvp.eventbus.idempotency.nats-kv-bucket` | `String` | `cvp_eventbus_idempotency` | `@NotBlank` | JetStream Key-Value bucket name auto-created when `type=NATS_KV`. |
| `cvp.eventbus.idempotency.redis-key-prefix` | `String` | `cvp:eventbus:idem:` | `@NotBlank` | Prefix prepended to scoped keys when `type=REDIS`. |

### 3.3 NATS Connection & Consumer Runtime Properties

| Property | Type | Default | Constraints | Description & Guidance |
|---|---|---|---|---|
| `cvp.eventbus.nats.enabled` | `boolean` | `true` | — | Enables NATS connection, publisher, stream initializer, and consumer managers. |
| `cvp.eventbus.nats.servers` | `List<String>` | `["nats://localhost:4222"]` | `@NotEmpty` | List of NATS cluster URLs (e.g., `nats://nats-1:4222`, `nats://nats-2:4222`). Provide all cluster nodes in production for resilient reconnects. |
| `cvp.eventbus.nats.connection-name` | `String` | `cvp-eventbus-v2` | `@NotBlank` | Identifier visible in NATS server monitoring (`/connz`). Set to `<service-name>-eventbus-v2`. |
| `cvp.eventbus.nats.connection-timeout` | `Duration` | `10s` | `@NotNull` | Timeout when establishing the initial TCP/TLS connection to NATS. |
| `cvp.eventbus.nats.reconnect-wait` | `Duration` | `2s` | `@NotNull` | Wait interval between reconnect attempts after a disconnect. |
| `cvp.eventbus.nats.max-reconnects` | `int` | `-1` | — | Maximum reconnect attempts (`-1` = infinite reconnects, recommended for production microservices). |
| `cvp.eventbus.nats.username` | `String` | `null` | optional | Optional NATS username (used with `password` when `token` is blank). |
| `cvp.eventbus.nats.password` | `String` | `null` | optional | Optional NATS password. Inject via environment variable / secret manager — never commit secrets. |
| `cvp.eventbus.nats.token` | `String` | `null` | optional | Optional NATS auth token. Takes precedence over `username`/`password` if non-blank. |
| `cvp.eventbus.nats.default-stream-storage-type` | `StorageType` | `File` | `@NotNull` | Default JetStream storage (`File` for durable disk persistence in prod; `Memory` for fast ephemeral tests). Immutable on existing streams. |
| `cvp.eventbus.nats.ack-wait` | `Duration` | `30s` | `@NotNull` | Default time JetStream waits for an ACK before redelivering a message. Overridable per handler via `CvpNatsHandlerConfigCustomizer#ackWait`. |
| `cvp.eventbus.nats.nak-delay` | `Duration` | `2s` | `@NotNull` | Default backoff delay sent with `nakWithDelay(...)` on transient failures. Overridable per handler. |
| `cvp.eventbus.nats.fetch-timeout` | `Duration` | `500ms` | `@NotNull` | Pull-fetch wait timeout per poll cycle on durable consumers. Lower = faster shutdown responsiveness; higher = fewer empty polls. |
| `cvp.eventbus.nats.batch-window` | `Duration` | `50ms` | `@NotNull` | Micro-batch accumulation window for non-durable Core NATS handlers when `batchSize() > 1`. |
| `cvp.eventbus.nats.heartbeat-interval` | `Duration` | `10s` | `@NotNull` | Interval for automatic `inProgress()` heartbeats while a durable batch executes. Automatically clamped to `<= ackWait / 2` (min `50ms`). |
| `cvp.eventbus.nats.consumer-regen-backoff` | `Duration` | `500ms` | `@NotNull` | Delay before regenerating a durable consumer if it was externally deleted or lost. |
| `cvp.eventbus.nats.shutdown-drain-timeout` | `Duration` | `15s` | `@NotNull` | Maximum wait during Spring shutdown for in-flight batches to finish and ACK before closing connections. Align with Kubernetes `terminationGracePeriodSeconds`. |

---

## 4. Type-Safe Subjects & Partitioning (`CvpEventBusSubjects`)

`CvpEventBusSubject` has a package-private constructor so invalid subjects are impossible to pass at runtime. Always construct subjects via `CvpEventBusSubjects`:

| Factory Method | Result Example | Notes |
|---|---|---|
| `CvpEventBusSubjects.from("cvp.audit.events")` | `cvp.audit.events` | Validated dot-delimited tokens matching `[A-Za-z0-9_\-*>$]+`. |
| `CvpEventBusSubjects.buildFrom(prefix, part1, part2)` | `cvp.orders.v1.created` | Composes a `CvpEventBusSubjectPrefix` with subject parts. |
| `CvpEventBusSubjects.partitionOf(base, 2)` | `cvp.orders.created.partition.2` | Rejects wildcards on `base`; requires `partitionIndex >= 0`. |
| `CvpEventBusSubjects.resolvePartitionForKey(base, orderId, 4)` | `cvp.orders.created.partition.<0..3>` | Deterministic `Math.floorMod(key.hashCode(), totalPartitions)`. Returns `base` unchanged when `totalPartitions == 1`. |
| `CvpEventBusSubjects.dlqOf(base)` | `cvp.orders.created.dlq` | Replaces `*` or `>` with `wildcard` before appending `.dlq` so the DLQ destination is always publishable. |

### Partitioning Rules
1. **Consumer side:** Set `numberOfPartitions() > 1` on your `CvpEventHandler`. `NatsDurableEventConsumerManager` automatically creates one dedicated JetStream durable consumer per partition (`<durableName>-p0`, `<durableName>-p1`, ...) subscribing to `<subject>.partition.0` .. `<subject>.partition.<N-1>`.
2. **Publisher side:** Call `publishDurablePartitioned(baseSubject, partitionKey, totalPartitions, ...)` with the **exact same `totalPartitions`** as the consumer.
3. **Strict per-key ordering:** Combine `numberOfPartitions() = N` with `numberOfInstances() = 1` (one worker per partition) so all events sharing a `partitionKey` (such as `orderId`) are processed strictly sequentially while scaling horizontally across `N` partitions.

---

## 5. Publishing Events (`CvpEventPublisher` & `CvpCloudEventFactory`)

`CvpEventPublisher` is thread-safe and exposes 4 publishing modes across sync and async APIs:

| Delivery Mode | Sync Method | Async Method | Broker Guarantee |
|---|---|---|---|
| **Durable CloudEvent (convenience)** | `publishDurable(subject, eventType, payload)` | `publishDurableAsync(subject, eventType, payload)` | JetStream persisted (`PublishAck`), at-least-once |
| **Durable CloudEvent (full control)** | `publishDurable(subject, cloudEvent)` | `publishDurableAsync(subject, cloudEvent)` | JetStream persisted (`PublishAck`), custom headers/extensions |
| **Fire-and-Forget CloudEvent** | `publish(subject, eventType, payload)` / `publish(subject, cloudEvent)` | `publishAsync(...)` | Core NATS, at-most-once, zero persistence latency |
| **Partitioned Durable CloudEvent** | `publishDurablePartitioned(base, key, partitions, eventType, payload)` | — | Deterministic routing to `<base>.partition.<idx>` |
| **Raw Binary (`RawEvent`)** | `publishRaw(subject, raw)` / `publishRawDurable(subject, raw)` / `publishRawDurablePartitioned(...)` | `publishRawAsync(...)` / `publishRawDurableAsync(...)` | Zero CloudEvents parsing; stamps `x-cvp-event-id` & `Nats-Msg-Id` |

### Adding Tracing & Business Extensions with `CvpCloudEventFactory`

When you need `subject`, `correlationid`, `traceparent`, or `tenantid` (which automatically flow into SLF4J MDC on the consumer side), build the `CloudEvent` via `CvpCloudEventFactory`:

```java
@Service
public class CheckoutEventPublisher {

    private final CvpEventPublisher publisher;
    private final CvpCloudEventFactory eventFactory;

    public CheckoutEventPublisher(CvpEventPublisher publisher, CvpCloudEventFactory eventFactory) {
        this.publisher = publisher;
        this.eventFactory = eventFactory;
    }

    public PublishResult publishWithTracing(
            OrderCreatedEvent payload,
            String correlationId,
            String traceparent,
            String tenantId
    ) {
        CloudEvent event = eventFactory.create(
                "com.convpack.order.created.v1",
                payload.getOrderId(), // CloudEvents 'subject' attribute
                payload,
                Map.of(
                        CvpCloudEventFactory.EXT_CORRELATION_ID, correlationId,
                        CvpCloudEventFactory.EXT_TRACEPARENT, traceparent,
                        CvpCloudEventFactory.EXT_TENANT_ID, tenantId
                )
        );

        // Route deterministically by orderId across 4 partitions
        return publisher.publishDurablePartitioned(
                OrderSubjects.ORDER_CREATED,
                payload.getOrderId(),
                4,
                event
        );
    }
}
```

> **Extension Naming Rule:** Per CloudEvents v1.0, extension keys must match `[a-z0-9]{1,20}` (lowercase alphanumeric only — no hyphens or underscores). `CvpCloudEventFactory` enforces this eagerly.

### Serializer Auto-Selection (`CompositeEventSerializer`)
- Any `com.google.protobuf.Message` / `MessageLite` payload → `ProtobufEventSerializer` (`datacontenttype: application/protobuf`, `dataschema` auto-populated from descriptor full name).
- Any Java `record` / POJO → `JsonEventSerializer` using Jackson 3 (`datacontenttype: application/json`).
- Custom serializer: register any Spring `@Bean` implementing `EventSerializer`; `CompositeEventSerializer` automatically includes it.

---

## 6. Consuming Events (`CvpEventHandler`) & Common Recipes

### Complete `CvpEventHandler` Override Reference

| Method | Return Type | Default | Constraint | Purpose |
|---|---|---|---|---|
| `handlerType()` | `CvpBrokerType` | *Required* | Non-null | Target broker (`CvpBrokerType.NATS`). |
| `subject()` | `CvpEventBusSubject` | *Required* | Non-null | Logical subject built via `CvpEventBusSubjects`. |
| `isDurable()` | `boolean` | `false` | — | `true` = JetStream Pull consumer (at-least-once); `false` = Core NATS fire-and-forget (at-most-once). |
| `useCloudEvent()` | `boolean` | `true` | — | `true` = decode to `CloudEvent` & call `handle(List<CloudEvent>)`; `false` = call `handleRaw(List<RawEvent>)`. |
| `numberOfInstances()` | `int` | `1` | `>= 1` | Concurrent Virtual Thread workers **per partition**. For non-durable with `> 1`, automatically joins a shared Core NATS queue group. |
| `batchSize()` | `int` | `1` | `>= 1` | Max messages fetched per cycle (or micro-batched within `batchWindow` for non-durable). |
| `consumeDelay()` | `Duration` | `Duration.ZERO` | `>= 0` | Pacing delay between fetch cycles (useful for downstream rate-limiting). |
| `numberOfPartitions()` | `int` | `1` | `>= 1` | When `> 1`, subscribes to `<subject>.partition.0` .. `<subject>.partition.<N-1>`. |
| `maxDeliver()` | `int` | `3` | `>= 1` | Max delivery attempts before routing to `<subject>.dlq` + `term()`. Overridable via `configCustomizer().maxDeliver(...)`. |
| `useIdempotencyStore()` | `boolean` | `false` | — | Enables automatic two-phase `"0"` → `"1"` deduplication via `CvpEventBusIdempotencyStore`. |
| `idempotencyTtl()` | `Duration` | `24h` | `> 0` | Retention TTL written to the idempotency store for this handler. |
| `configCustomizer()` | `CvpEventBusHandlerConfigCustomizer` | `null` | Matching `brokerType()` | Optional `CvpNatsHandlerConfigCustomizer` for native JetStream and pull-loop tuning. |
| `handle(List<CloudEvent>)` | `List<CloudEvent>` | *Throws UOE* | Required if `useCloudEvent() == true` | Business logic for CloudEvents batches. Return `null` (ACK all), `List.of()` (NAK all), or subset (partial ACK/NAK). |
| `handleRaw(List<RawEvent>)` | `List<RawEvent>` | *Throws UOE* | Required if `useCloudEvent() == false` | Business logic for raw binary batches. Same return semantics as `handle`. |

### Recipe A — Durable Batch Handler with Partial Ack/Nak & Protobuf Deserialization

```java
@Component
public class OrderBillingHandler implements CvpEventHandler {

    private final EventSerializer serializer;
    private final BillingService billingService;

    public OrderBillingHandler(EventSerializer serializer, BillingService billingService) {
        this.serializer = serializer;
        this.billingService = billingService;
    }

    @Override public CvpBrokerType handlerType() { return CvpBrokerType.NATS; }
    @Override public CvpEventBusSubject subject() { return OrderSubjects.ORDER_CREATED; }
    @Override public boolean isDurable() { return true; }
    @Override public int numberOfPartitions() { return 4; }
    @Override public int numberOfInstances() { return 1; } // 1 worker per partition = strict per-key order
    @Override public int batchSize() { return 25; }
    @Override public boolean useIdempotencyStore() { return true; }
    @Override public Duration idempotencyTtl() { return Duration.ofHours(48); }

    @Override
    public List<CloudEvent> handle(List<CloudEvent> events) {
        List<CloudEvent> succeeded = new ArrayList<>(events.size());
        for (CloudEvent event : events) {
            OrderCreatedEvent order = serializer.deserializeData(event, OrderCreatedEvent.class);
            if (billingService.tryCharge(order)) {
                succeeded.add(event); // ACK + mark "1" in idempotency store
            }
            // Omitted events stay "0" and are NAKed for retry (up to maxDeliver -> DLQ)
        }
        return succeeded;
    }
}
```

### Recipe B — Fire-and-Forget Core NATS Consumer (Cache Invalidation / Metrics)

```java
@Component
public class ProductCacheInvalidator implements CvpEventHandler {

    private final EventSerializer serializer;

    public ProductCacheInvalidator(EventSerializer serializer) {
        this.serializer = serializer;
    }

    @Override public CvpBrokerType handlerType() { return CvpBrokerType.NATS; }
    @Override public CvpEventBusSubject subject() { return CvpEventBusSubjects.from("cvp.catalog.updated"); }
    @Override public boolean isDurable() { return false; } // Core NATS, at-most-once
    @Override public int numberOfInstances() { return 2; } // Auto-joins shared queue group
    @Override public int batchSize() { return 10; }        // Micro-batched over batchWindow (50ms)

    @Override
    public List<CloudEvent> handle(List<CloudEvent> events) {
        for (CloudEvent event : events) {
            CatalogUpdatedDto dto = serializer.deserializeData(event, CatalogUpdatedDto.class);
            evictCache(dto.productId());
        }
        return null;
    }
}
```

### Recipe C — High-Throughput Raw Binary Consumer (`useCloudEvent() == false`)

```java
@Component
public class TelemetryRawHandler implements CvpEventHandler {

    @Override public CvpBrokerType handlerType() { return CvpBrokerType.NATS; }
    @Override public CvpEventBusSubject subject() { return CvpEventBusSubjects.from("cvp.telemetry.raw"); }
    @Override public boolean isDurable() { return true; }
    @Override public boolean useCloudEvent() { return false; }
    @Override public int batchSize() { return 100; }

    @Override
    public List<RawEvent> handleRaw(List<RawEvent> events) {
        for (RawEvent raw : events) {
            // raw.eventId() resolved from x-cvp-event-id -> Nats-Msg-Id -> ce-id -> stream-seq
            ingestRawFrame(raw.eventId(), raw.data());
        }
        return null;
    }
}
```

---

## 7. Tuning Consumers (`CvpNatsHandlerConfigCustomizer`)

Override `configCustomizer()` on any `CvpEventHandler` to customize native JetStream `ConsumerConfiguration` and v2 runtime settings. Every field is optional (`null` inherits convention / `application.yaml` defaults).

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
            .dlqSubject(CvpEventBusSubjects.from("cvp.orders.billing.dlq"))
            .metadata(Map.of("team", "billing", "tier", "critical"))
            .build();
}
```

### 7.1 `cvp-eventbus-v2` Runtime & Routing Overrides

| Builder Method | Type | Default / Inheritance | Description |
|---|---|---|---|
| `streamName(String)` | `String` | Auto-discovered or `CVP_<SUBJECT>` | Explicit JetStream stream name to bind this consumer to. |
| `queueGroup(String)` | `String` | `cvp-q-<Handler>-<subject>` | Core NATS load-balancing queue group (non-durable handlers only). |
| `dlqSubject(CvpEventBusSubject)` | `CvpEventBusSubject` | `<subject>.dlq` | Explicit concrete (non-wildcard) Dead-Letter Queue subject override. |
| `nakDelay(Duration)` | `Duration` | `cvp.eventbus.nats.nak-delay` (`2s`) | Redelivery delay passed to `nakWithDelay(...)` (must be `>= 0`). |
| `fetchTimeout(Duration)` | `Duration` | `cvp.eventbus.nats.fetch-timeout` (`500ms`) | Pull-fetch wait duration per poll cycle (must be `> 0`). |
| `batchWindow(Duration)` | `Duration` | `cvp.eventbus.nats.batch-window` (`50ms`) | Micro-batch window for non-durable Core NATS handlers (`>= 0`). |
| `heartbeatInterval(Duration)` | `Duration` | `cvp.eventbus.nats.heartbeat-interval` (`10s`) | Interval for automatic `inProgress()` heartbeats (clamped to `<= ackWait / 2`). |
| `consumerRegenBackoff(Duration)` | `Duration` | `cvp.eventbus.nats.consumer-regen-backoff` (`500ms`) | Wait before recreating a deleted/lost JetStream consumer (`>= 0`). |

### 7.2 Native JetStream `ConsumerConfiguration` Options

| Builder Method | Type | Default / Validation | Description |
|---|---|---|---|
| `durableName(String)` | `String` | `<Handler>_<subject>[_p<N>]` | Stable JetStream durable consumer name (`-p<index>` appended when `numberOfPartitions() > 1`). |
| `consumerName(String)` | `String` | `null` | Optional NATS 2.9+ consumer `name` field. |
| `description(String)` | `String` | `null` | Human-readable consumer description stored on the NATS server. |
| `deliverPolicy(DeliverPolicy)` | `DeliverPolicy` | `DeliverPolicy.All` | `All`, `Last`, `New`, `ByStartSequence` (requires `startSequence`), `ByStartTime` (requires `startTime`), or `LastPerSubject`. |
| `startSequence(Long)` | `Long` | `null` (`>= 1`) | Starting stream sequence when `deliverPolicy = ByStartSequence`. |
| `startTime(ZonedDateTime)` | `ZonedDateTime` | `null` | Starting timestamp when `deliverPolicy = ByStartTime`. |
| `ackPolicy(AckPolicy)` | `AckPolicy` | `AckPolicy.Explicit` | **Invariant:** Durable pull consumers strictly enforce `AckPolicy.Explicit` (any other value fails startup). |
| `ackWait(Duration)` | `Duration` | `cvp.eventbus.nats.ack-wait` (`30s`) | Server wait window before redelivering unacknowledged messages (`> 0`). |
| `maxDeliver(Integer)` | `Integer` | `handler.maxDeliver()` (`3`) | Overrides `CvpEventHandler#maxDeliver()` when non-null (`>= 1`). |
| `maxAckPending(Long)` | `Long` | Computed from batch & instances | Max in-flight unacknowledged messages allowed for this consumer (`>= 1`). |
| `replayPolicy(ReplayPolicy)` | `ReplayPolicy` | `ReplayPolicy.Instant` | `Instant` (as fast as possible) or `Original` (preserve original inter-message timing). |
| `filterSubject(String)` | `String` | Handler's resolved subject | Explicit single filter subject override (ignored if `filterSubjects` is set). |
| `filterSubjects(List<String>)` | `List<String>` | `null` | NATS 2.10+ multi-subject filter list (no blank entries). |
| `backOff(List<Duration>)` | `List<Duration>` | `null` (all `> 0`) | Server-side graduated redelivery backoff schedule (e.g., `2s`, `10s`, `30s`). |
| `rateLimit(Long)` | `Long` | `null` (`>= 1`) | Max delivery rate in bits/second. |
| `sampleFrequency(String)` | `String` | `null` | Percentage of ACKs sampled for NATS metrics (e.g., `"100%"`). |
| `maxPullWaiting(Long)` | `Long` | `null` (`>= 1`) | Max concurrent waiting pull requests allowed on the server. |
| `maxBatch(Long)` | `Long` | `null` (`>= 1`) | Server-side upper bound on messages per pull request. |
| `maxBytes(Long)` | `Long` | `null` (`>= 1`) | Server-side upper bound on bytes per pull request. |
| `maxExpires(Duration)` | `Duration` | `null` (`> 0`) | Server-side max expiration duration for a pull request. |
| `inactiveThreshold(Duration)` | `Duration` | `null` (`> 0`) | Inactivity period before JetStream cleans up the consumer. |
| `numReplicas(Integer)` | `Integer` | Inherit stream | Raft replicas for consumer state (use odd numbers `1`, `3`, `5` in clusters). |
| `memStorage(Boolean)` | `Boolean` | Inherit stream | Forces consumer state into memory when `true`. |
| `headersOnly(Boolean)` | `Boolean` | `false` | Delivers only headers without payload bytes when `true`. |
| `metadata(Map<String, String>)` | `Map<String, String>` | `null` | Arbitrary server-side key/value tags on the consumer. |
| `pauseUntil(ZonedDateTime)` | `ZonedDateTime` | `null` | NATS 2.11+ scheduled consumer pause until timestamp. |
| `priorityPolicy(PriorityPolicy)` | `PriorityPolicy` | `null` | NATS 2.11+ pull priority routing (requires non-empty `priorityGroups`). |
| `priorityGroups(List<String>)` | `List<String>` | `null` | Priority group names when `priorityPolicy` is configured. |
| `nativeConsumerCustomizer` | `Consumer<ConsumerConfiguration.Builder>` | `null` | Low-level escape hatch run after all builder fields (`AckPolicy.Explicit` is still re-enforced afterward). |

> **Push-Consumer Fields Rejected:** Setting `deliverSubject` or `deliverGroup` on a durable handler fails startup validation because `cvp-eventbus-v2` durable consumers use JetStream Pull semantics exclusively.

---

## 8. Declarative Stream Provisioning (`CvpEventBusDurableStreamInitializer`)

Instead of relying on auto-created default streams or writing raw `JetStreamManagement` code, declare a Spring `@Component` implementing `CvpEventBusDurableStreamInitializer`.

`CvpEventBusV2Lifecycle` guarantees **Phase 1 (Stream Initialization)** finishes completely before **Phase 2 (Consumer Binding)** begins. When durable consumers subsequently bind, `NatsDurableEventConsumerManager` performs **wildcard-aware auto-merge** (e.g., recognizing that `cvp.orders.>` already covers `cvp.orders.created.partition.0` and `cvp.orders.created.dlq`), preventing JetStream subject-overlap errors.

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
        return List.of(OrderSubjects.ALL_ORDERS); // "cvp.orders.>"
    }

    @Override
    public boolean autoUpdate() {
        return true; // Safely updates mutable fields on existing streams while preserving StorageType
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
                .metadata(Map.of("domain", "orders"))
                .build();
    }
}
```

### `CvpNatsStreamConfigCustomizer` Options Reference

| Category | Builder Methods | Validation / Notes |
|---|---|---|
| **Storage & Retention** | `description(String)`, `storageType(StorageType)`, `retentionPolicy(RetentionPolicy)`, `discardPolicy(DiscardPolicy)`, `discardNewPerSubject(Boolean)`, `compressionOption(CompressionOption)` | `storageType` (`File`/`Memory`) and `retentionPolicy` (`Limits`/`Interest`/`WorkQueue`) are **immutable after creation**; on `autoUpdate()`, existing values are safely preserved with a warning log. |
| **Capacity & Limits** | `maxMessages(Long)`, `maxMessagesPerSubject(Long)`, `maxBytes(Long)`, `maximumMessageSize(Integer)`, `maxAge(Duration)`, `maxConsumers(Long)`, `consumerLimits(ConsumerLimits)` | `maxAge` must be non-negative; `-1` means unlimited for count/byte limits. |
| **HA & Deduplication** | `replicas(Integer)`, `duplicateWindow(Duration)`, `placement(Placement)`, `noAck(Boolean)` | `replicas` must be between `1` and `5` (prefer odd `1`, `3`, `5`). `duplicateWindow` deduplicates `Nats-Msg-Id` (set automatically to `ce-id` / `eventId`). |
| **Access & Governance** | `allowDirect(Boolean)`, `mirrorDirect(Boolean)`, `allowRollup(Boolean)`, `denyDelete(Boolean)`, `denyPurge(Boolean)`, `sealed(Boolean)`, `firstSequence(Long)`, `subjectDeleteMarkerTtl(Duration)` | `firstSequence >= 1` (applied on creation only). `sealed(true)` makes the stream read-only. |
| **Routing & Topology** | `mirror(Mirror)`, `sources(List<Source>)`, `republish(Republish)`, `subjectTransform(SubjectTransform)`, `extraSubjects(List<CvpEventBusSubject>)`, `metadata(Map<String, String>)`, `nativeStreamCustomizer` | `extraSubjects` are validated and merged with `initializer.subjects()`. |

---

## 9. Error Handling, `Cvp*Exception` Behavior, Batch Ack/Nak & DLQ

### 9.1 Shared `Cvp*Exception` Hierarchy (Broker-Agnostic Contract)

All five exception classes live in `com.convpack.eventbus.v2.api.exception` and apply to **every** `CvpBrokerType` backend (`NATS`, and future `KAFKA` / `RABBITMQ` adapters):

```text
CvpEventBusException                      (extends RuntimeException)
 ├── CvpInvalidEventHandlerException      (fail-fast startup contract/customizer validation)
 ├── CvpRetryableEventException           (transient failure; optional Duration retryDelay)
 └── CvpNonRetryableEventException        (permanent failure; immediate DLQ / dead-letter)
      └── CvpEventSerializationException  (encode/decode failure; treated as poison pill)
```

- **`CvpEventSerializationException` extends `CvpNonRetryableEventException`**, guaranteeing malformed wire bytes or schema mismatches are never retried endlessly on any broker.
- **`CvpRetryableEventException`** exposes `Optional<Duration> retryDelay()` so handlers can request a custom backoff delay before broker redelivery.

### 9.2 Exact Runtime Behavior Matrix (`NATS.io` Reference Implementation)

| Exception | Thrown Where / By | Durable (JetStream Pull) | Non-Durable (Core NATS) | Startup / Publisher / Store |
|---|---|---|---|---|
| `CvpInvalidEventHandlerException` | `HandlerContractValidator`, `CvpNatsStreamInitializerManager`, or consumer managers (`configCustomizer()` mismatch) | Fails startup fast before any pull worker starts | Fails startup fast before subscribing | Aborts Spring `SmartLifecycle` startup |
| `CvpEventSerializationException` | `NatsCloudEventCodec`, `CompositeEventSerializer`, `JsonEventSerializer`, `ProtobufEventSerializer` | **Pre-handler decode failure:** isolated per message — routes raw frame to `<subject>.dlq` (`cvp-dlq-reason: decode-failure: ...`) and calls `term()`, while valid siblings continue. **Thrown inside `handle()` / `handleRaw()`:** caught as `CvpNonRetryableEventException` — routes **entire pending batch** to DLQ and calls `term()` immediately. Idempotency stays `"0"`. | **Pre-handler decode:** logged at `ERROR` and dropped per message. **Thrown in handler:** logged at `ERROR` and dropped. | **Publish encode failure:** propagates synchronously before send. |
| `CvpNonRetryableEventException` | Handler code for permanent business/invariant violations (or subclass `CvpEventSerializationException`) | Caught before generic `RuntimeException`: routes **every message in the pending batch** to `<subject>.dlq` (`cvp-dlq-reason` = exception message) and calls `term()` immediately (bypasses `maxDeliver`). Idempotency stays `"0"`. | Caught by generic `RuntimeException` handler: logged at `ERROR` and dropped. No retry, no DLQ, no `term`. | Not thrown by publisher/store. |
| `CvpRetryableEventException` | Handler code for transient failures (optional `Duration retryDelay`) | Reads `ex.retryDelay().orElse(defaultNakDelay)` and **honors custom backoff**. Evaluates **every pending message** against `maxDeliver`: `< maxDeliver` → `nakWithDelay(delay)` (`nak()` if zero/negative); `>= maxDeliver` → DLQ (`max-deliveries-exceeded (X/Y)`) + `term()`. Idempotency stays `"0"`. | Caught by generic `RuntimeException` handler: logged at `ERROR` and dropped. `retryDelay` is ignored. | Not thrown by publisher/store. |
| `CvpEventBusException` (base) | Stream/consumer provisioning, JetStream publish ack/async errors, `NatsKvIdempotencyStore` I/O | Store I/O failure escapes to worker loop (`catch (RuntimeException)`), logs error, resets `ConsumerContext`, sleeps `consumerRegenBackoff`, leaves messages unacked for `ackWait` redelivery. | Escapes to worker loop, logs error, sleeps `consumerRegenBackoff`. | **Provisioning:** aborts startup. **Sync durable publish:** thrown directly. **Async durable publish:** fails returned `CompletableFuture` wrapped in `CvpEventBusException`. |

### 9.3 Exact Return-Value Outcome Matrix (Durable Consumers)

| Handler Result / Thrown Exception | Idempotency Action | Broker Action (NATS JetStream) |
|---|---|---|
| `return null` | Marks all events `"1"` | **ACKs all** events in batch |
| `return List.of()` (empty list) | Leaves all events `"0"` | **NAKs all** events in batch (`nakWithDelay`) — strict-order retry |
| `return subset` | Marks returned events `"1"`; omitted stay `"0"` | **ACKs** returned events (matched by CloudEvent `id` / `RawEvent.eventId`); **NAKs** omitted events |
| Throws `CvpRetryableEventException` | Leaves all pending events `"0"` | **NAKs** entire batch with `retryDelay().orElse(defaultNakDelay)` (up to `maxDeliver`) |
| Throws any other `RuntimeException` | Leaves all pending events `"0"` | **NAKs** entire batch with default `nakDelay` (up to `maxDeliver`) |
| Throws `CvpNonRetryableEventException` or `CvpEventSerializationException` | Leaves all pending events `"0"` | Publishes **entire pending batch** immediately to `<subject>.dlq` and calls **`term()`** (zero retries) |

> **Subtle Behavior — Batch-Wide Blast Radius:** Throwing `CvpNonRetryableEventException`, `CvpRetryableEventException`, or `RuntimeException` inside a batch handler affects **every pending item in that batch**. When `batchSize() > 1`, handle per-item errors inside the loop and return a subset list whenever you want healthy sibling events to ACK independently.

### 9.4 Max-Deliver to DLQ Flow & Headers (NATS.io)
When a message is NAKed and reaches `deliveredCount >= maxDeliver` (default `3`), `NatsDurableEventConsumerManager`:
1. Publishes the original payload and headers to `<original_subject>.dlq` (or custom `dlqSubject`), stripping `Nats-Msg-Id` so JetStream never deduplicates the DLQ write, and adding three diagnostic headers:
   - `cvp-dlq-reason` — Failure reason or exception message
   - `cvp-dlq-original-subject` — Original NATS subject (including `.partition.<N>` if partitioned)
   - `cvp-dlq-delivery-count` — Final delivery count string (e.g., `"3"`)
2. Calls `term()` on the original JetStream message so it stops blocking the consumer.

### 9.5 Practical Code Examples

#### A. Custom `retryDelay`, `CvpNonRetryableEventException` & Batch Isolation

```java
@Override
public List<CloudEvent> handle(List<CloudEvent> events) {
    // 1. Single-event or strict-order batch: throwing affects the whole pending batch
    if (events.size() == 1) {
        CloudEvent single = events.getFirst();
        OrderCreatedEvent order;
        try {
            order = serializer.deserializeData(single, OrderCreatedEvent.class);
        } catch (CvpEventSerializationException ex) {
            // Extends CvpNonRetryableEventException -> immediate DLQ + term(), preserve cause
            throw ex;
        }
        if (order.getOrderId().isBlank()) {
            throw new CvpNonRetryableEventException("OrderCreatedEvent missing required order_id");
        }
        try {
            inventoryClient.reserve(order);
            return null; // ACK
        } catch (RateLimitedException ex) {
            // Custom backoff overrides cvp.eventbus.nats.nak-delay for this retry cycle
            throw new CvpRetryableEventException("Inventory rate-limited", ex, Duration.ofSeconds(15));
        }
    }

    // 2. Multi-event batch: catch per item so one bad event never poisons healthy siblings
    List<CloudEvent> acked = new ArrayList<>(events.size());
    for (CloudEvent event : events) {
        try {
            OrderCreatedEvent order = serializer.deserializeData(event, OrderCreatedEvent.class);
            inventoryClient.reserve(order);
            acked.add(event);
        } catch (CvpEventSerializationException ex) {
            log.error("Poison payload for event id={}; sending to internal review", event.getId(), ex);
            poisonEventRecorder.recordAndAlert(event, ex);
            acked.add(event); // ACK only after durably recording the bad event
        } catch (TransientHttpException ex) {
            // Omit from 'acked' so earlier healthy items ACK while this item NAKs with default nakDelay
            log.warn("Transient failure for event id={}; leaving for retry", event.getId());
        }
    }
    return acked;
}
```

#### B. Handling `CvpEventBusException` on Sync & Async Durable Publish

```java
public void emitOrderSafely(OrderCreatedEvent payload) {
    try {
        // Sync durable publish throws CvpEventSerializationException (encode) or CvpEventBusException (broker I/O)
        PublishResult ack = publisher.publishDurable(
                OrderSubjects.ORDER_CREATED, "com.convpack.order.created.v1", payload);
        log.debug("Confirmed durable publish stream={} seq={}", ack.stream(), ack.sequence());
    } catch (CvpEventSerializationException ex) {
        // Permanent payload/contract bug: retrying the same payload will not help
        log.error("Failed to serialize OrderCreatedEvent: {}", ex.getMessage(), ex);
        throw ex;
    } catch (CvpEventBusException ex) {
        // Transient broker/network error: persist to outbox or retry upstream
        log.warn("Durable publish failed; schedule retry", ex);
        throw ex;
    }
}

public CompletableFuture<PublishResult> emitOrderAsync(OrderCreatedEvent payload) {
    return publisher.publishDurableAsync(OrderSubjects.ORDER_CREATED, "com.convpack.order.created.v1", payload)
            .whenComplete((result, error) -> {
                if (error != null) {
                    // Async broker failures arrive wrapped in CvpEventBusException (inside CompletionException)
                    log.error("Async durable publish failed: {}", error.getMessage(), error);
                }
            });
}
```

### 9.6 Developer Best Practices (`Cvp*Exception`)

**Do:**
- **Always preserve the original `cause`** when throwing `CvpRetryableEventException(message, cause, retryDelay)` or `CvpNonRetryableEventException(message, cause)`.
- **Use `CvpRetryableEventException` with a tailored `Duration retryDelay`** for rate-limiting (`429`) or downstream maintenance windows instead of sleeping on the consumer Virtual Thread.
- **Let `CvpEventSerializationException` propagate** for single-event handlers so malformed payloads go straight to DLQ instead of burning `maxDeliver` attempts.
- **Prefer partial-batch return lists** when `batchSize() > 1` so one failing event does not trigger DLQ or retries for unrelated healthy events in the same batch.
- **Keep idempotent side effects** inside `handle(...)` / `handleRaw(...)`: idempotency keys stay `"0"` on every retry/DLQ path so redeliveries and DLQ replays remain safe.
- **Unit-test contract validation (`HandlerContractValidator.validate(...)`) and failure paths** (verifying `CvpInvalidEventHandlerException`, `CvpRetryableEventException` with `retryDelay()`, and `CvpNonRetryableEventException`).

**Avoid:**
- **Never swallow `CvpNonRetryableEventException` or `CvpEventSerializationException`** and return `null` without recording/alerting — that silently drops data permanently.
- **Never throw `CvpNonRetryableEventException` inside a loop over a healthy multi-event batch** — it immediately routes **all** pending events in that batch to DLQ and calls `term()`.
- **Never rely on `CvpRetryableEventException` / `retryDelay` for non-durable Core NATS handlers** — fire-and-forget consumers log and drop all exceptions without retrying.
- **Never log raw binary payloads or sensitive PII** when logging exception messages at `INFO`/`WARN` level (log `ce_id`, `ce_type`, and exception summary via SLF4J MDC instead).

---

## 10. Two-Phase Idempotency & Custom Store Integration

### How Two-Phase Deduplication Works (`"0"` → `"1"`)
When a handler overrides `useIdempotencyStore() { return true; }`:
1. **Key Scoping:** `IdempotencyKeyBuilder.buildKey(handlerScope, eventId)` produces `<sanitizedHandlerScope>.<sanitizedEventId>`. Two different handlers listening to the same subject never collide.
2. **Pre-Execution Check:**
   - Stored value is `"1"` → duplicate delivery; **skip handler** and immediately **ACK**.
   - Stored value is absent or `"0"` → write `"0"` (in-progress) and pass the event to `handle` / `handleRaw`.
3. **Post-Execution Finalization:**
   - Only events finalized as ACKed are promoted to `"1"` before calling broker `ack()`.
   - Events that fail, throw, or are omitted from the returned subset remain `"0"`, allowing safe redelivery on the next attempt or after a pod crash.

### Backend Selection & Precedence

| Precedence | Backend | Activation | Best For |
|---|---|---|---|
| **1 (Highest)** | `CvpEventBusIdempotencyCustomStore` bean | Register any Spring `@Component` implementing `CvpEventBusIdempotencyCustomStore` | Transactional PostgreSQL/JPA, MongoDB, DynamoDB, or custom shared store |
| **2** | `RedisIdempotencyStore` | `cvp.eventbus.idempotency.type: REDIS` + `spring-boot-starter-data-redis` on classpath | Existing Redis clusters with high-throughput TTL expiry |
| **2** | `NatsKvIdempotencyStore` | `cvp.eventbus.idempotency.type: NATS_KV` | Distributed microservices without adding Redis (uses JetStream KV bucket) |
| **3 (Fallback)** | `InMemoryIdempotencyStore` | Default (`IN_MEMORY`) | Local dev, single-instance tools, and unit tests (not shared across pods) |

### Plugging In a Custom Database Idempotency Store

```java
@Component
public class PostgresIdempotencyStore implements CvpEventBusIdempotencyCustomStore {

    private final IdempotencyRepository repository;

    public PostgresIdempotencyStore(IdempotencyRepository repository) {
        this.repository = repository;
    }

    @Override
    public Optional<String> get(String key) {
        return repository.findActiveStatus(key, Instant.now());
    }

    @Override
    public void put(String key, String value) {
        put(key, value, Duration.ofHours(24));
    }

    @Override
    public void put(String key, String value, Duration ttl) {
        repository.upsert(key, value, Instant.now().plus(ttl));
    }

    @Override
    public void remove(String key) {
        repository.deleteById(key);
    }

    @Override
    public void clear() {
        repository.deleteAll();
    }
}
```

---

## 11. Observability (SLF4J MDC), Heartbeats, Self-Healing & Graceful Shutdown

### Automatic SLF4J MDC Propagation
`EventMdcContext` automatically populates SLF4J MDC for Virtual Thread handler execution and restores previous values on exit:

| MDC Key | Source |
|---|---|
| `ce_id` | CloudEvent `id` |
| `ce_type` | CloudEvent `type` (or `<subject>[batch=<N>]` at batch scope) |
| `ce_source` | CloudEvent `source` URI (or handler class name at batch scope) |
| `correlationid` | CloudEvent extension `correlationid` |
| `traceparent` | CloudEvent W3C Distributed Tracing extension `traceparent` |

Add them to your `logback-spring.xml` pattern:

```xml
<pattern>%d{ISO8601} %-5level [%thread] [ce_id=%X{ce_id} corr=%X{correlationid} trace=%X{traceparent}] %logger{36} - %msg%n</pattern>
```

### Automatic `inProgress()` Heartbeats
For durable consumers, a background scheduler (`cvp-nats-durable-heartbeat`) automatically sends `msg.inProgress()` on every pending message in an active batch at `min(heartbeatInterval, ackWait / 2)` so slow downstream calls never suffer premature JetStream redelivery.

### Self-Healing Consumer Regeneration
If an operator or NATS server cleanup deletes a durable consumer or stream at runtime, `NatsDurableEventConsumerManager` detects the condition (via API errors or periodic health probes after idle fetch cycles), waits `consumerRegenBackoff`, re-provisions the stream/consumer, and resumes pulling without restarting the microservice.

### Graceful Shutdown
`CvpEventBusV2Lifecycle` runs at `SmartLifecycle` phase `Integer.MAX_VALUE - 100`. On `SIGTERM`, it stops fetching new batches and waits up to `cvp.eventbus.nats.shutdown-drain-timeout` (default `15s`) for all in-flight batches to finish and ACK before Spring closes the NATS `Connection`.

---

## 12. Testing Your Integration (Unit + Testcontainers)

### 12.1 Fast Unit Test (Contract Validation + Handler Logic)

Always verify your handler passes `HandlerContractValidator.validate(...)` so contract errors are caught in CI before deployment:

```java
class OrderCreatedHandlerTest {

    @Test
    void validatesHandlerContractAndProcessesBatch() {
        EventSerializer serializer = new CompositeEventSerializer(
                List.of(new ProtobufEventSerializer(), new JsonEventSerializer()));
        CvpCloudEventFactory factory = new CvpCloudEventFactory(
                URI.create("urn:convpack:order-test"), serializer);

        OrderCreatedHandler handler = new OrderCreatedHandler(serializer);

        // Fails fast if handlerType/subject/customizer/override rules are violated
        HandlerContractValidator.validate(handler);

        OrderCreatedEvent payload = OrderCreatedEvent.newBuilder()
                .setOrderId("ORD-1001")
                .setCustomerId("CUST-42")
                .setTotalAmountCents(19900)
                .setCurrency("USD")
                .build();

        CloudEvent event = factory.create("com.convpack.order.created.v1", payload);
        List<CloudEvent> acked = handler.handle(List.of(event));

        assertThat(acked).isNull(); // null == ACK all
    }
}
```

### 12.2 Real NATS JetStream Integration Test (Testcontainers)

Use the official `nats:2.10-alpine` image with `-js` and Spring `@DynamicPropertySource`:

```java
@SpringBootTest
@Testcontainers(disabledWithoutDocker = true)
class OrderEventFlowIT {

    @Container
    static final GenericContainer<?> NATS = new GenericContainer<>("nats:2.10-alpine")
            .withCommand("-js")
            .withExposedPorts(4222);

    @DynamicPropertySource
    static void registerNatsProps(DynamicPropertyRegistry registry) {
        registry.add("cvp.eventbus.nats.servers[0]",
                () -> "nats://" + NATS.getHost() + ":" + NATS.getMappedPort(4222));
        registry.add("cvp.eventbus.nats.default-stream-storage-type", () -> "Memory");
        registry.add("cvp.eventbus.idempotency.type", () -> "NATS_KV");
    }

    @Autowired
    CvpEventPublisher publisher;

    @Test
    void publishesAndConsumesDurably() {
        OrderCreatedEvent payload = OrderCreatedEvent.newBuilder()
                .setOrderId("ORD-2001")
                .setCustomerId("CUST-99")
                .setTotalAmountCents(4500)
                .setCurrency("USD")
                .build();

        PublishResult receipt = publisher.publishDurable(
                OrderSubjects.ORDER_CREATED,
                "com.convpack.order.created.v1",
                payload
        );

        assertThat(receipt.durable()).isTrue();
        assertThat(receipt.sequence()).isGreaterThan(0);
    }
}
```

---

## 13. Troubleshooting & Production Readiness Checklist

### Common Startup & Runtime Errors

| Error / Symptom | Root Cause | Fix |
|---|---|---|
| `CvpInvalidEventHandlerException: declares useCloudEvent()=true and MUST override handle(List<CloudEvent>)` | You left `useCloudEvent()` as `true` (default) but only implemented `handleRaw(...)`, or forgot to override `handle(...)`. | Override `handle(List<CloudEvent>)`, or override `useCloudEvent() { return false; }` if building a raw handler. |
| `CvpInvalidEventHandlerException: Durable NATS pull consumers require AckPolicy.Explicit` | Your `CvpNatsHandlerConfigCustomizer` set `ackPolicy(AckPolicy.None)` or `AckPolicy.All`. | Remove `.ackPolicy(...)` or set `AckPolicy.Explicit`. |
| `CvpInvalidEventHandlerException: deliverSubject is push-consumer only` | Push-consumer fields (`deliverSubject` / `deliverGroup`) were set on a durable pull handler. | Remove push-only fields; durable consumers in v2 are Pull-only. |
| `CvpInvalidEventHandlerException: priorityGroups must be non-empty when priorityPolicy is configured` | `priorityPolicy(...)` was set without `priorityGroups(...)`. | Provide at least one group in `.priorityGroups(List.of("primary"))`. |
| `CvpInvalidEventHandlerException: startSequence must be set when deliverPolicy is ByStartSequence` | Missing companion field for `ByStartSequence` or `ByStartTime`. | Supply `.startSequence(1L)` or `.startTime(ZonedDateTime.now())`. |
| Messages go straight to `<subject>.dlq` on delivery 1 | `CvpEventSerializationException` (malformed JSON/Protobuf or missing `ce-*` headers) or `CvpNonRetryableEventException` was thrown. | Inspect `cvp-dlq-reason` header on `<subject>.dlq` and verify publisher `cvp-content-mode` / Protobuf schema compatibility. |
| Warning: `ignoring immutable change to StorageType` | Existing JetStream stream was created with a different `StorageType` (`Memory` vs `File`). | Either match the existing stream's storage type or recreate the stream during a maintenance window. |
| Duplicate processing across multiple Kubernetes pods | `cvp.eventbus.idempotency.type` is still `IN_MEMORY` (per-JVM only). | Switch to `NATS_KV`, `REDIS`, or register a `CvpEventBusIdempotencyCustomStore` bean. |
| `CvpEventBusSubjects` throws `IllegalArgumentException` on publish | Attempted to publish to a wildcard subject (`*` or `>`). | Wildcards are allowed for stream initializers and subscriptions only; publish destinations must be concrete subjects. |
| Healthy sibling messages landed in `<subject>.dlq` alongside one bad message | `CvpNonRetryableEventException` or `CvpEventSerializationException` was thrown inside a multi-event `handle()` / `handleRaw()` batch. | Catch per-item errors inside the loop, durably record/DLQ the bad event individually, and return the healthy subset list instead of throwing for the whole batch. |
| Async durable publish fails with `CompletionException` wrapping `CvpEventBusException` | Broker I/O or JetStream error during `publishDurableAsync(...)` / `publishRawDurableAsync(...)`. | Handle failures inside `.whenComplete(...)` or `.exceptionally(...)` and inspect `error.getCause()` for `CvpEventBusException` details. |

### Production Readiness Checklist

- [ ] Set a unique, descriptive `cvp.eventbus.cloudevents.source` (`urn:convpack:<service-name>`) and `cvp.eventbus.nats.connection-name`.
- [ ] Configure all NATS cluster URLs in `cvp.eventbus.nats.servers` with `max-reconnects: -1` and auth credentials (`token` or `username`/`password`) via secrets/env vars.
- [ ] Declare explicit `CvpEventBusDurableStreamInitializer` beans with `StorageType.File`, `replicas(3)` (for clustered NATS), `maxAge`, `maxBytes`, and `CompressionOption.S2`.
- [ ] Switch `cvp.eventbus.idempotency.type` from `IN_MEMORY` to `NATS_KV`, `REDIS`, or a `CvpEventBusIdempotencyCustomStore` for all multi-replica durable consumers.
- [ ] Verify publisher `totalPartitions` matches consumer `numberOfPartitions()` exactly on every partitioned subject.
- [ ] Set explicit `durableName(...)` in `CvpNatsHandlerConfigCustomizer` for critical consumers so refactoring the Java class name never creates a brand-new consumer cursor.
- [ ] Monitor and alert on `<subject>.dlq` streams and include `ce_id`, `correlationid`, and `traceparent` in structured logs.
- [ ] Align `cvp.eventbus.nats.shutdown-drain-timeout` below your orchestrator's `terminationGracePeriodSeconds` (e.g., `15s` drain vs `30s` pod termination grace).

---

## 14. Apache Kafka (`CvpBrokerType.KAFKA`) — Planned (Not Yet Implemented)

> **Status: Planned — Not yet implemented.** `CvpBrokerType.KAFKA` is reserved in the shared API, but no Kafka runtime adapter, Spring properties, or broker-specific customizer class exists in this repository yet.

### What Already Works Unchanged (Shared Core)
- `CvpEventHandler` (`handlerType() == CvpBrokerType.KAFKA`), `CvpEventPublisher`, and `RawEvent`
- `CvpEventBusSubject`, `CvpEventBusSubjectPrefix`, and `CvpEventBusSubjects`
- `CvpCloudEventFactory`, `EventSerializer`, `ProtobufEventSerializer`, and `JsonEventSerializer`
- `CvpEventBusIdempotencyStore` & `CvpEventBusIdempotencyCustomStore` (two-phase `"0"` → `"1"`)
- All five shared `Cvp*Exception` classes and their retry vs. dead-letter semantic contracts

### Reserved Integration Outline (For Future Update)
- **CloudEvents Binding:** Official Kafka protocol binding using `ce_` headers (Binary Mode default) or Structured Mode (`application/cloudevents+json`, `application/cloudevents+protobuf`).
- **Topology & Routing:** Topic / consumer-group mapping and topic initializer equivalent of `CvpEventBusDurableStreamInitializer`.
- **Customizer Slot:** Broker-typed handler and topic customizers implementing `CvpEventBusHandlerConfigCustomizer` / `CvpEventBusStreamConfigCustomizer`.
- **Error & DLQ Contract:** Map `CvpRetryableEventException` (with optional `retryDelay`) to retry backoff / retry topics up to max deliveries, and `CvpNonRetryableEventException` / `CvpEventSerializationException` straight to dead-letter topic (DLT).
- **Configuration & Tests:** Document actual `application.yaml` properties and Testcontainers Kafka recipes once the adapter module is implemented.

---

## 15. RabbitMQ (`CvpBrokerType.RABBITMQ`) — Planned (Not Yet Implemented)

> **Status: Planned — Not yet implemented.** `CvpBrokerType.RABBITMQ` is reserved in the shared API, but no RabbitMQ runtime adapter, Spring properties, or broker-specific customizer class exists in this repository yet.

### What Already Works Unchanged (Shared Core)
- `CvpEventHandler` (`handlerType() == CvpBrokerType.RABBITMQ`), `CvpEventPublisher`, and `RawEvent`
- `CvpEventBusSubject`, `CvpEventBusSubjectPrefix`, and `CvpEventBusSubjects`
- `CvpCloudEventFactory`, `EventSerializer`, `ProtobufEventSerializer`, and `JsonEventSerializer`
- `CvpEventBusIdempotencyStore` & `CvpEventBusIdempotencyCustomStore` (two-phase `"0"` → `"1"`)
- All five shared `Cvp*Exception` classes and their retry vs. dead-letter semantic contracts

### Reserved Integration Outline (For Future Update)
- **CloudEvents Binding:** Official AMQP protocol binding mapping attributes to `cloudEvents:` properties (Binary Mode default) or Structured Mode.
- **Topology & Routing:** Exchange, durable queue, routing key, and Dead-Letter Exchange (DLX) provisioning.
- **Customizer Slot:** Broker-typed handler and topology customizers implementing `CvpEventBusHandlerConfigCustomizer` / `CvpEventBusStreamConfigCustomizer`.
- **Error & DLQ Contract:** Map `CvpRetryableEventException` (with optional `retryDelay`) to delayed requeue/retry queue up to max deliveries, and `CvpNonRetryableEventException` / `CvpEventSerializationException` to reject/nack without requeue into the configured DLX.
- **Configuration & Tests:** Document actual `application.yaml` properties and Testcontainers RabbitMQ recipes once the adapter module is implemented.
