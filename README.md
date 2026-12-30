# ConvPack Common Libraries (`cvp-*`)

A multi-module **Java 21** & **Spring Boot 4.1.1** repository (`com.convpack:project-template:1.0.0`) containing reusable platform libraries, shared Protobuf schemas, a sample Spring Boot application skeleton, and an interactive documentation Explorer web app.

> **Interactive Documentation Explorer:** This repository also includes a local web UI (`npm run dev` on port `3000`) for browsing modules, Protobuf schemas, Architecture & ADRs, sequence flows, CloudEvents/Raw wire examples, customizer codegen, Spring YAML generation, the Integration Guide, and the interactive `v1` vs `v2` comparison tool.

---

## Tech Stack (Root `pom.xml`)

| Component | Version |
| --- | --- |
| Java | `21` |
| Spring Boot Parent / Dependencies | `4.1.1` |
| CloudEvents Java SDK | `5.1.0` (`api`, `core`, `json-jackson3`, `protobuf`) |
| Protobuf (`protobuf-java` / `protobuf-maven-plugin`) | `4.35.1` / `5.1.7` |
| NATS Client (`io.nats:jnats`) | `2.27.0` |
| Testcontainers BOM | `1.20.6` |
| Lombok | `1.18.46` |
| Java UUID Generator | `5.2.0` |

---

## Module Overview & Status

Statuses below are engineering readiness estimates based on the current codebase structure, test coverage, and documentation completeness.

| Module / Directory | Status | Role & Scope | Main / Test Files | Detailed Docs |
| --- | --- | --- | --- | --- |
| [`cvp-eventbus-v2`](./cvp-eventbus-v2/) | **Ready to Use** *(Recommended — NATS.io)* · *Kafka & RabbitMQ Planned* | Declarative, broker-agnostic CloudEvents v1.0 & `RawEvent` bus with batch ACK/NAK, deterministic partitioning, two-phase idempotency (`InMemory`, `NATS_KV`, `Redis`, custom), auto heartbeats, `maxDeliver` → DLQ, self-healing consumers, declarative stream initializers, and `Cvp*Exception` hierarchy. | `45` / `8` Java | [README](./cvp-eventbus-v2/README.md) · [Integration Guide](./cvp-eventbus-v2/docs/INTEGRATION_GUIDE.md) · [Architecture & ADRs](./cvp-eventbus-v2/docs/ARCHITECTURE_AND_DECISIONS.md) · [Sequence Flows](./cvp-eventbus-v2/docs/sequence-flows/README.md) · [v1 vs v2 Report](./cvp-eventbus-v2/docs/V1_VS_V2_COMPARISON.md) |
| [`cvp-eventbus`](./cvp-eventbus/) *(v1)* | **Maintenance / Legacy** *(Still Usable)* | Earlier single-event CloudEvents v1.0 bus with typed handlers (`TypedCvpEventHandler<T>`, `DurableTypedCvpEventHandler<T>`), imperative `AckContext`, NATS runtime, in-JVM `ConsoleEventBus`, and preview Kafka config/mapper classes (no Kafka runtime). Superseded by `cvp-eventbus-v2` for new NATS.io services. | `42` / `5` Java | [Architecture & ADRs](./cvp-eventbus/docs/ARCHITECTURE_AND_DECISIONS.md) · [Sequence Flows](./cvp-eventbus/docs/sequence-flows/README.md) · [v1 vs v2 Report](./cvp-eventbus-v2/docs/V1_VS_V2_COMPARISON.md) |
| [`cvp-proto`](./cvp-proto/) | **Ready to Use** | Compiles shared `.proto` schemas from root [`./proto/`](./proto/) during Maven `generate-sources` and provides `ProtoCodec`, `ProtoParserRegistry`, `ProtoSchemaResolver`, and `ProtoSerializationException`. | `4` / `1` Java | [`pom.xml`](./cvp-proto/pom.xml) · No standalone README yet |
| [`proto/`](./proto/) | **On Developing** *(Schema Source)* | Repository-root single source of truth for shared Protobuf contracts (currently contains `order_events.proto`). Consumed automatically by `cvp-proto`. | `1` `.proto` | [`order_events.proto`](./proto/order_events.proto) |
| [`cvp-common`](./cvp-common/) | **On Developing** *(Early)* | Shared datetime configuration/utilities (`CvpDatetimeConfig`, `CvpDatetimeUtils`, `CvpTimezone`) and repository audit helpers (`CvpSnapUserInfo`, `RepoModelCreator`, `RepoModelUpdater`). Needs tests and standard Spring Boot `AutoConfiguration.imports` registration (`CvpCommonAutoConfig` is currently in the default package). | `7` / `0` Java | [`pom.xml`](./cvp-common/pom.xml) · No standalone README yet |
| [`cvp-security`](./cvp-security/) | **On Developing** *(Early Draft)* | Minimal Spring Security starter draft with `CvpSecurityConfig` (conditional `SecurityFilterChain` toggled by `cvp-security.enabled`, CSRF/CORS currently commented out) and `CvpUserInfo`. Needs authentication wiring and tests before production use. | `2` / `0` Java | [`pom.xml`](./cvp-security/pom.xml) · No standalone README yet |
| [`app-construct`](./app-construct/) | **Template / Sample App** | Reference layered Spring Boot Web + Security blueprint (`controller` → `usecase` → `service` → `repo` under `com.convpack.app_construct.*`) wired to `cvp-common` and `cvp-security` for scaffolding new services or skills. Optional starters (JPA, Actuator, OpenAPI, test starters) remain commented out in `pom.xml`. | `18` / `0` Java | [README](./app-construct/README.md) · [`pom.xml`](./app-construct/pom.xml) |
| **Explorer Web App** ([`src/`](./src/), [`server.ts`](./server.ts)) | **Ready to Use** *(Internal Docs Tool)* | Interactive React + Vite + Express UI serving live repository summaries, parsed Protobuf schemas, Architecture & ADRs, Mermaid sequence diagrams, wire format inspector, code/YAML generators, Integration Guide, and `v1` vs `v2` decision helper. | Node.js / TS | [`package.json`](./package.json) |

### Status Legend

- **Ready to Use** — Core APIs, auto-configuration, docs, and tests are in place for internal adoption.
- **Maintenance / Legacy** — Functional and usable for existing callers or specific legacy ergonomics (`ConsoleEventBus`, single-event `AckContext`), but new work targets the successor module.
- **On Developing** — Initial classes exist, but missing features, hardening, auto-configuration polish, or automated tests before production readiness.
- **Template / Sample App** — Example/reference service skeleton rather than a reusable library.
- **Planned** — Reserved contract/enum value with no broker runtime implementation yet.

---

## Documentation Index

### `cvp-eventbus-v2` (Recommended EventBus)
- [Package README](./cvp-eventbus-v2/README.md) — Quick overview of subjects, handlers, partitioning, ack/nak/DLQ, idempotency, customizers, and stream initializers.
- [Developer Integration Guide](./cvp-eventbus-v2/docs/INTEGRATION_GUIDE.md) — Step-by-step onboarding, `application.yaml` reference, `Cvp*Exception` behavior & best practices, NATS.io recipes, plus reserved placeholders for Apache Kafka and RabbitMQ.
- [Architecture, Data Strategy & ADRs](./cvp-eventbus-v2/docs/ARCHITECTURE_AND_DECISIONS.md) — Broker-agnostic layered architecture, broker tech stack support matrix, reliability strategy, and ADR-001 through ADR-008.
- [Sequence Flow Diagrams](./cvp-eventbus-v2/docs/sequence-flows/README.md) — Five Mermaid sequence diagrams:
  - [01 — Startup, Stream Initializers & Customizers](./cvp-eventbus-v2/docs/sequence-flows/01-startup-stream-initializer-and-customizers.md)
  - [02 — Outbound Publish (CloudEvents, Raw & Partitions)](./cvp-eventbus-v2/docs/sequence-flows/02-outbound-publish-cloudevents-raw-and-partitions.md)
  - [03 — Durable Batch, Idempotency, Ack/Nak & DLQ](./cvp-eventbus-v2/docs/sequence-flows/03-durable-batch-idempotency-ack-nak-and-dlq.md)
  - [04 — Self-Healing Consumer Regeneration](./cvp-eventbus-v2/docs/sequence-flows/04-self-healing-consumer-regeneration.md)
  - [05 — Non-Durable Micro-Batch & Graceful Shutdown](./cvp-eventbus-v2/docs/sequence-flows/05-nondurable-microbatch-and-graceful-shutdown.md)
- [Example `application-eventbus-v2-example.yaml`](./cvp-eventbus-v2/src/main/resources/application-eventbus-v2-example.yaml) — Ready-to-copy Spring Boot configuration sample.

### `cvp-eventbus` (v1)
- [Architecture & ADRs (`v1`)](./cvp-eventbus/docs/ARCHITECTURE_AND_DECISIONS.md)
- [Sequence Flow Diagrams (`v1`)](./cvp-eventbus/docs/sequence-flows/README.md) — Five Mermaid sequence diagrams:
  - [01 — Startup & Provisioning](./cvp-eventbus/docs/sequence-flows/01-startup-and-provisioning.md)
  - [02 — Outbound Publish](./cvp-eventbus/docs/sequence-flows/02-outbound-publish.md)
  - [03 — Core Inbound Fire-and-Forget](./cvp-eventbus/docs/sequence-flows/03-core-inbound-fire-and-forget.md)
  - [04 — Durable Inbound Retry & DLQ](./cvp-eventbus/docs/sequence-flows/04-durable-inbound-retry-dlq.md)
  - [05 — Graceful Shutdown Drain](./cvp-eventbus/docs/sequence-flows/05-graceful-shutdown-drain.md)

### Cross-Version Comparison
- [`cvp-eventbus` (v1) vs. `cvp-eventbus-v2` Comparison Report](./cvp-eventbus-v2/docs/V1_VS_V2_COMPARISON.md) — Side-by-side comparison across architecture, abstractions, organization, developer UX, configuration, reliability, broker support, trade-offs, and the `v1 → v2` migration checklist.

### `app-construct` (Service Blueprint)
- [Blueprint README](./app-construct/README.md) — Package boundary (`com.convpack.app_construct.*`), four-layer slice conventions (`controller` → `usecase` → `service` → `repo`), `RepoModelCreator` / `RepoModelUpdater` pattern, and checklist for scaffolding new repositories or skills.

---

## Quick Start Commands

### Java / Maven Build

Requires **JDK 21+** (and Docker for Testcontainers integration tests such as NATS JetStream):

```bash
# Build all modules and generate Protobuf classes from ./proto/
./mvnw clean test-compile

# Run tests for a specific module (e.g., cvp-eventbus-v2)
./mvnw -pl cvp-proto,cvp-eventbus-v2 test

# Build & install libraries locally without running tests
./mvnw clean install -DskipTests
```

### Interactive Documentation Explorer (Node.js)

```bash
npm install
npm run dev      # Starts Express + Vite Explorer on http://localhost:3000
npm run lint     # Runs TypeScript type-checking (tsc --noEmit)
npm run build    # Builds production frontend bundle
npx tsx --test src/lib/explorer.test.ts
```

---

## Which EventBus Module Should I Pick?

- **New NATS.io / JetStream services:** Start with **`cvp-eventbus-v2`** — see the [Integration Guide](./cvp-eventbus-v2/docs/INTEGRATION_GUIDE.md).
- **Existing `v1` services, single-event typed handlers (`TypedCvpEventHandler<T>`), imperative `AckContext`, or broker-free `ConsoleEventBus`:** Keep or use **`cvp-eventbus` (v1)**.
- **Need Apache Kafka or RabbitMQ?** `CvpBrokerType.KAFKA` and `CvpBrokerType.RABBITMQ` are **planned** placeholders in `cvp-eventbus-v2` (not yet implemented). See [Section 14](./cvp-eventbus-v2/docs/INTEGRATION_GUIDE.md#14-apache-kafka-cvpbrokertypekafka--planned-not-yet-implemented) and [Section 15](./cvp-eventbus-v2/docs/INTEGRATION_GUIDE.md#15-rabbitmq-cvpbrokertyperabbitmq--planned-not-yet-implemented) of the Integration Guide.
- **Not sure?** Review the [`v1` vs `v2` Comparison Report](./cvp-eventbus-v2/docs/V1_VS_V2_COMPARISON.md) or use the interactive **v1 vs v2 Comparison** decision helper in the Explorer UI.
