# CVP EventBus v2 — Sequence Flow Diagrams

End-to-end Mermaid sequence diagrams demonstrating how `cvp-eventbus-v2` components collaborate at startup, publish time, durable batch processing, self-healing consumer recovery, and graceful shutdown.

1. [01. Startup, Stream Initializer & Customizer Provisioning](./01-startup-stream-initializer-and-customizers.md)
2. [02. Outbound Publish: CloudEvents, RawEvent & Partition Routing](./02-outbound-publish-cloudevents-raw-and-partitions.md)
3. [03. Durable Batch, Two-Phase Idempotency, Ack/Nak & MaxDeliver DLQ](./03-durable-batch-idempotency-ack-nak-and-dlq.md)
4. [04. Self-Healing Durable Consumer Regeneration](./04-self-healing-consumer-regeneration.md)
5. [05. Non-Durable Core Micro-Batch & Graceful Shutdown Drain](./05-nondurable-microbatch-and-graceful-shutdown.md)

See also [Architecture, Data Strategy & Key Decisions (ADRs)](../ARCHITECTURE_AND_DECISIONS.md).
