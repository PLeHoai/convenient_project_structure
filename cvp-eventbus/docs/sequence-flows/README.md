# CVP EventBus Sequence Flows

This guide splits the end-to-end message lifecycle of `cvp-eventbus` and `cvp-proto` into five focused, layer-by-layer Mermaid sequence diagrams so engineers can trace exact Java classes and method calls without visual crowding.

## Uniform Left-to-Right Layer Map

Every diagram follows the same architectural ordering from left to right:

1. **Application Layer** — Consuming microservice publisher/handler beans (`CvpEventBusHandler`, `CvpEventHandler`, `DurableCvpEventHandler`, `TypedCvpEventHandler<T>`, `DurableTypedCvpEventHandler<T>`).
2. **Spring Boot AutoConfig & Lifecycle Layer** — `CvpEventBusAutoConfiguration`, `EventBusProperties`, `CvpEventBusLifecycle` (`SmartLifecycle`).
3. **Core API & Dispatch Layer** — `CvpCloudEventFactory`, `CvpEventBusSubject`, `CvpHandlerConfigCustomizer`, `EventHandlerDispatcher`, `EventMdcContext`.
4. **Serialization & `cvp-proto` Layer** — `CompositeEventSerializer`, `ProtobufEventSerializer` (`ProtoCodec`, `ProtoParserRegistry`, `ProtoSchemaResolver`), `JsonEventSerializer` (Jackson 3).
5. **Broker Adapter Layer** — `NatsHandlerConfigCustomizer`, `NatsSubjectMapper`, `NatsCloudEventCodec`, `NatsEventPublisher`, `NatsEventConsumerContainer`, `NatsAckContext`, `ConsoleEventBus`.
6. **Broker Infrastructure Layer** — NATS Server (Core & JetStream).

## Diagram Index

- [01. Startup, `HandlerConfigCustomizer`, & Stream Provisioning](./01-startup-and-provisioning.md)
- [02. Outbound Event Publishing (JSON, `cvp-proto`, Binary & Structured)](./02-outbound-publish.md)
- [03. Fire-and-Forget Inbound Processing (Core NATS)](./03-core-inbound-fire-and-forget.md)
- [04. Durable Inbound Processing, Retry (`nack`), & Poison-Pill DLQ (`term`)](./04-durable-inbound-retry-dlq.md)
- [05. Graceful `SmartLifecycle` Shutdown & In-Flight Drain](./05-graceful-shutdown-drain.md)
