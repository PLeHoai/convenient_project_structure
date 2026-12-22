# CVP EventBus v2 — Sequence Flow Diagrams

End-to-end Mermaid sequence diagrams demonstrating how `cvp-eventbus-v2` components collaborate at startup, publish time, durable batch processing, self-healing consumer recovery, and graceful shutdown.

> **Scope Note:** The shared lifecycle, validation, two-phase idempotency, batch ack/nak, and `Cvp*Exception` contracts shown here apply to **all** `CvpBrokerType` backends (`NATS`, `KAFKA`, `RABBITMQ`). Diagrams below currently illustrate the **NATS.io** reference implementation; **Apache Kafka** and **RabbitMQ** sequence diagrams will be added when those broker modules are implemented.

1. [01. Startup, Stream Initializer & Customizer Provisioning](./01-startup-stream-initializer-and-customizers.md) *(Shared lifecycle · NATS.io)*
2. [02. Outbound Publish: CloudEvents, RawEvent & Partition Routing](./02-outbound-publish-cloudevents-raw-and-partitions.md) *(Shared API · NATS.io)*
3. [03. Durable Batch, Two-Phase Idempotency, Ack/Nak & MaxDeliver DLQ](./03-durable-batch-idempotency-ack-nak-and-dlq.md) *(Shared contract · NATS.io)*
4. [04. Self-Healing Durable Consumer Regeneration](./04-self-healing-consumer-regeneration.md) *(NATS.io)*
5. [05. Non-Durable Core Micro-Batch & Graceful Shutdown Drain](./05-nondurable-microbatch-and-graceful-shutdown.md) *(Shared shutdown · NATS.io)*

See also [Architecture, Data Strategy & Key Decisions (ADRs)](../ARCHITECTURE_AND_DECISIONS.md) and [Developer Integration Guide](../INTEGRATION_GUIDE.md).
