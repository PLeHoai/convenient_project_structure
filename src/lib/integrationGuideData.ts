export type ConfigScope = 'all' | 'yaml' | 'handler' | 'consumer-customizer' | 'stream-customizer';

export interface ConfigOptionItem {
  id: string;
  scope: Exclude<ConfigScope, 'all'>;
  group: string;
  name: string;
  type: string;
  defaultValue: string;
  validation: string;
  description: string;
  productionTip?: string;
}

export type GuideRecipeId =
  | 'quickstart'
  | 'subjects'
  | 'publishing'
  | 'consuming'
  | 'customizers'
  | 'idempotency'
  | 'errors-dlq'
  | 'testing';

export type PayloadStyle = 'PROTOBUF' | 'JSON' | 'RAW';
export type DeliveryStyle = 'DURABLE' | 'FIRE_AND_FORGET';

export interface CodeBlockSpec {
  filename: string;
  language: 'xml' | 'yaml' | 'java';
  code: string;
}

export interface GuideRecipe {
  id: GuideRecipeId;
  stepNumber: string;
  title: string;
  summary: string;
  developerWhy: string;
  keyTakeaways: string[];
  blocks: CodeBlockSpec[];
}

export interface TroubleshootingRow {
  symptom: string;
  cause: string;
  resolution: string;
}

export interface ReadinessCheckItem {
  id: string;
  category: string;
  title: string;
  detail: string;
}

export type BrokerStackId = 'NATS' | 'KAFKA' | 'RABBITMQ';

export interface BrokerStackSpec {
  id: BrokerStackId;
  label: string;
  status: 'implemented' | 'planned';
  summary: string;
  sharedContractsNote: string;
  plannedProtocolItems: Array<{ area: string; expectation: string }>;
}

export interface ExceptionBehaviorRow {
  exceptionClass: string;
  extendsClass: string;
  origin: string;
  durableBehavior: string;
  nonDurableBehavior: string;
  startupPublisherStore: string;
}

export interface ExceptionBestPractices {
  doItems: string[];
  avoidItems: string[];
}

export const RECIPE_SCOPE_LABELS: Record<GuideRecipeId, 'Shared (All Brokers)' | 'Shared + NATS.io' | 'NATS.io'> = {
  quickstart: 'Shared + NATS.io',
  subjects: 'Shared (All Brokers)',
  publishing: 'Shared (All Brokers)',
  consuming: 'Shared (All Brokers)',
  customizers: 'NATS.io',
  idempotency: 'Shared (All Brokers)',
  'errors-dlq': 'Shared + NATS.io',
  testing: 'Shared + NATS.io',
};

export const BROKER_STACK_CATALOG: BrokerStackSpec[] = [
  {
    id: 'NATS',
    label: 'NATS.io',
    status: 'implemented',
    summary: 'Reference implementation built on official io.nats:jnats supporting Core NATS (fire-and-forget) and JetStream Pull (durable).',
    sharedContractsNote: 'Shared core APIs (CvpEventHandler, CvpEventPublisher, CvpEventBusSubjects, EventSerializer, CvpEventBusIdempotencyStore, and Cvp*Exception) apply to all CvpBrokerType backends — not only NATS.io.',
    plannedProtocolItems: [],
  },
  {
    id: 'KAFKA',
    label: 'Kafka (Planned)',
    status: 'planned',
    summary: 'CvpBrokerType.KAFKA is reserved in the shared API, but the Kafka adapter, Spring properties, and topic customizers are not yet implemented in this repository.',
    sharedContractsNote: 'When implemented, Apache Kafka will reuse CvpEventHandler, CvpEventPublisher, RawEvent, CvpEventBusSubjects, CvpCloudEventFactory, EventSerializer, two-phase idempotency, and all five Cvp*Exception contracts unchanged.',
    plannedProtocolItems: [
      { area: 'CloudEvents Binding', expectation: 'Official Kafka protocol binding using ce_ headers (Binary Mode default) or Structured Mode (application/cloudevents+json / +protobuf).' },
      { area: 'Topology & Routing', expectation: 'Topic and consumer-group mapping paired with a declarative topic initializer implementing CvpEventBusDurableStreamInitializer.' },
      { area: 'Customizer Slot', expectation: 'Broker-typed customizers implementing CvpEventBusHandlerConfigCustomizer and CvpEventBusStreamConfigCustomizer.' },
      { area: 'Cvp*Exception Mapping', expectation: 'CvpRetryableEventException (with optional retryDelay) to retry backoff / retry topics up to max deliveries; CvpNonRetryableEventException & CvpEventSerializationException straight to dead-letter topic (DLT).' },
    ],
  },
  {
    id: 'RABBITMQ',
    label: 'RabbitMQ (Planned)',
    status: 'planned',
    summary: 'CvpBrokerType.RABBITMQ is reserved in the shared API, but the RabbitMQ adapter, Spring properties, and topology customizers are not yet implemented in this repository.',
    sharedContractsNote: 'When implemented, RabbitMQ will reuse CvpEventHandler, CvpEventPublisher, RawEvent, CvpEventBusSubjects, CvpCloudEventFactory, EventSerializer, two-phase idempotency, and all five Cvp*Exception contracts unchanged.',
    plannedProtocolItems: [
      { area: 'CloudEvents Binding', expectation: 'Official AMQP protocol binding mapping attributes to cloudEvents: properties (Binary Mode default) or Structured Mode.' },
      { area: 'Topology & Routing', expectation: 'Exchange, durable queue, routing key, and Dead-Letter Exchange (DLX) provisioning.' },
      { area: 'Customizer Slot', expectation: 'Broker-typed customizers implementing CvpEventBusHandlerConfigCustomizer and CvpEventBusStreamConfigCustomizer.' },
      { area: 'Cvp*Exception Mapping', expectation: 'CvpRetryableEventException (with optional retryDelay) to delayed requeue/retry queue up to max deliveries; CvpNonRetryableEventException & CvpEventSerializationException to reject/nack without requeue into DLX.' },
    ],
  },
];

export const EXCEPTION_BEHAVIOR_MATRIX: ExceptionBehaviorRow[] = [
  {
    exceptionClass: 'CvpInvalidEventHandlerException',
    extendsClass: 'CvpEventBusException',
    origin: 'HandlerContractValidator, stream initializer manager, consumer managers',
    durableBehavior: 'Fails startup fast before any JetStream pull worker starts.',
    nonDurableBehavior: 'Fails startup fast before Core NATS subscription is created.',
    startupPublisherStore: 'Aborts Spring SmartLifecycle startup on invalid overrides, bounds, or wrong broker customizer type.',
  },
  {
    exceptionClass: 'CvpEventSerializationException',
    extendsClass: 'CvpNonRetryableEventException',
    origin: 'NatsCloudEventCodec, Composite/JSON/Protobuf serializers',
    durableBehavior: 'Pre-handler decode: isolated per message -> <subject>.dlq (decode-failure) + term(). Inside handle()/handleRaw(): routes entire pending batch to DLQ + term(). Idempotency stays "0".',
    nonDurableBehavior: 'Pre-handler decode or inside handler: logged at ERROR and dropped (no retry, no DLQ, no term).',
    startupPublisherStore: 'Publish encode failure propagates synchronously before broker send.',
  },
  {
    exceptionClass: 'CvpNonRetryableEventException',
    extendsClass: 'CvpEventBusException',
    origin: 'Handler business/invariant validation (or serialization subclass)',
    durableBehavior: 'Routes every pending message in the batch straight to <subject>.dlq and calls term() (bypasses maxDeliver). Idempotency stays "0".',
    nonDurableBehavior: 'Caught as RuntimeException: logged at ERROR and dropped (no retry, no DLQ, no term).',
    startupPublisherStore: 'Not thrown by publisher or idempotency store.',
  },
  {
    exceptionClass: 'CvpRetryableEventException',
    extendsClass: 'CvpEventBusException',
    origin: 'Handler transient failure (optional Duration retryDelay)',
    durableBehavior: 'Honors retryDelay().orElse(defaultNakDelay). Evaluates entire pending batch against maxDeliver: nakWithDelay(delay) if < maxDeliver, else DLQ + term(). Idempotency stays "0".',
    nonDurableBehavior: 'Caught as RuntimeException: logged at ERROR and dropped. retryDelay is ignored.',
    startupPublisherStore: 'Not thrown by publisher or idempotency store.',
  },
  {
    exceptionClass: 'CvpEventBusException',
    extendsClass: 'RuntimeException',
    origin: 'Stream/consumer provisioning, JetStream publish ack/async errors, NatsKvIdempotencyStore I/O',
    durableBehavior: 'Store I/O error escapes to worker loop, logs error, resets ConsumerContext, sleeps consumerRegenBackoff; messages stay unacked for ackWait redelivery.',
    nonDurableBehavior: 'Escapes to worker loop, logs error, and sleeps consumerRegenBackoff.',
    startupPublisherStore: 'Provisioning aborts startup. Sync durable publish throws directly. Async durable publish fails CompletableFuture wrapped in CvpEventBusException.',
  },
];

export const EXCEPTION_BEST_PRACTICES: ExceptionBestPractices = {
  doItems: [
    'Always preserve the original cause when wrapping errors in CvpRetryableEventException or CvpNonRetryableEventException.',
    'Use CvpRetryableEventException with a tailored Duration retryDelay for rate limits (429) instead of sleeping on a Virtual Thread.',
    'Let CvpEventSerializationException propagate on single-event handlers so poison pills go straight to DLQ.',
    'Return a partial subset list inside multi-event batches so one failing message does not affect healthy siblings.',
    'Keep handler side effects idempotent: keys remain "0" on retry, DLQ, and non-durable error paths.',
  ],
  avoidItems: [
    'Never swallow CvpNonRetryableEventException or CvpEventSerializationException and return null without recording/alerting.',
    'Never throw CvpNonRetryableEventException inside a loop over a healthy multi-event batch — it DLQs and terms all pending items.',
    'Never rely on CvpRetryableEventException or retryDelay for non-durable Core NATS handlers — they log and drop all exceptions.',
    'Never log raw binary payloads or secrets at INFO/WARN; rely on MDC keys (ce_id, correlationid, traceparent).',
  ],
};

export const CONFIG_SCOPE_LABELS: Record<ConfigScope, string> = {
  all: 'All Options',
  yaml: 'application.yaml',
  handler: 'CvpEventHandler',
  'consumer-customizer': 'Handler Customizer',
  'stream-customizer': 'Stream Customizer',
};

export const CONFIG_OPTIONS_CATALOG: ConfigOptionItem[] = [
  // ---- application.yaml (EventBusV2Properties) ----
  {
    id: 'yaml-enabled',
    scope: 'yaml',
    group: 'Root & CloudEvents',
    name: 'cvp.eventbus.enabled',
    type: 'boolean',
    defaultValue: 'true',
    validation: 'Optional',
    description: 'Master toggle enabling or disabling all cvp-eventbus-v2 auto-configuration beans.',
    productionTip: 'Set to false in @WebMvcTest or slice tests that do not require messaging.',
  },
  {
    id: 'yaml-ce-source',
    scope: 'yaml',
    group: 'Root & CloudEvents',
    name: 'cvp.eventbus.cloudevents.source',
    type: 'URI',
    defaultValue: 'urn:convpack:application',
    validation: '@NotNull',
    description: 'Default CloudEvents v1.0 source URI stamped by CvpCloudEventFactory on outbound events.',
    productionTip: 'Always set uniquely per microservice (e.g. urn:convpack:order-service).',
  },
  {
    id: 'yaml-ce-mode',
    scope: 'yaml',
    group: 'Root & CloudEvents',
    name: 'cvp.eventbus.cloudevents.cvp-content-mode',
    type: 'CvpContentMode',
    defaultValue: 'BINARY',
    validation: '@NotNull (BINARY | STRUCTURED)',
    description: 'Wire format for outbound CloudEvents: BINARY maps ce-* headers + raw payload body; STRUCTURED serializes the full envelope in the body.',
    productionTip: 'Keep BINARY as default for zero-copy routing and inspectable NATS headers.',
  },
  {
    id: 'yaml-idem-type',
    scope: 'yaml',
    group: 'Idempotency',
    name: 'cvp.eventbus.idempotency.type',
    type: 'IdempotencyStoreType',
    defaultValue: 'IN_MEMORY',
    validation: '@NotNull (IN_MEMORY | NATS_KV | REDIS)',
    description: 'Selects built-in two-phase ("0" -> "1") idempotency store. Automatically overridden if a CvpEventBusIdempotencyCustomStore bean exists.',
    productionTip: 'Never leave IN_MEMORY in multi-pod production deployments; use NATS_KV, REDIS, or a custom DB store.',
  },
  {
    id: 'yaml-idem-ttl',
    scope: 'yaml',
    group: 'Idempotency',
    name: 'cvp.eventbus.idempotency.default-ttl',
    type: 'Duration',
    defaultValue: '24h',
    validation: '@NotNull',
    description: 'Default TTL for stored idempotency keys. Overridable per handler via CvpEventHandler#idempotencyTtl().',
  },
  {
    id: 'yaml-idem-bucket',
    scope: 'yaml',
    group: 'Idempotency',
    name: 'cvp.eventbus.idempotency.nats-kv-bucket',
    type: 'String',
    defaultValue: 'cvp_eventbus_idempotency',
    validation: '@NotBlank',
    description: 'JetStream Key-Value bucket name auto-provisioned when idempotency.type=NATS_KV.',
  },
  {
    id: 'yaml-idem-redis-prefix',
    scope: 'yaml',
    group: 'Idempotency',
    name: 'cvp.eventbus.idempotency.redis-key-prefix',
    type: 'String',
    defaultValue: 'cvp:eventbus:idem:',
    validation: '@NotBlank',
    description: 'Key namespace prefix used when idempotency.type=REDIS (requires spring-boot-starter-data-redis).',
  },
  {
    id: 'yaml-nats-enabled',
    scope: 'yaml',
    group: 'NATS Connection',
    name: 'cvp.eventbus.nats.enabled',
    type: 'boolean',
    defaultValue: 'true',
    validation: 'Optional',
    description: 'Enables NATS connection, publisher, stream initializer manager, and consumer managers.',
  },
  {
    id: 'yaml-nats-servers',
    scope: 'yaml',
    group: 'NATS Connection',
    name: 'cvp.eventbus.nats.servers',
    type: 'List<String>',
    defaultValue: '["nats://localhost:4222"]',
    validation: '@NotEmpty, each @NotBlank',
    description: 'Seed URLs for connecting to a NATS server or cluster.',
    productionTip: 'Include all cluster node URLs for seamless failover.',
  },
  {
    id: 'yaml-nats-conn-name',
    scope: 'yaml',
    group: 'NATS Connection',
    name: 'cvp.eventbus.nats.connection-name',
    type: 'String',
    defaultValue: 'cvp-eventbus-v2',
    validation: '@NotBlank',
    description: 'Client identifier reported to NATS /connz monitoring endpoints.',
  },
  {
    id: 'yaml-nats-auth',
    scope: 'yaml',
    group: 'NATS Connection',
    name: 'cvp.eventbus.nats.{token | username & password}',
    type: 'String',
    defaultValue: 'null',
    validation: 'Optional (token takes precedence)',
    description: 'Authentication credentials for NATS. When token is non-blank, it takes precedence over username/password.',
    productionTip: 'Inject via environment variables or Kubernetes secrets; never hardcode in YAML.',
  },
  {
    id: 'yaml-nats-reconnect',
    scope: 'yaml',
    group: 'NATS Connection',
    name: 'cvp.eventbus.nats.{connection-timeout, reconnect-wait, max-reconnects}',
    type: 'Duration / Duration / int',
    defaultValue: '10s / 2s / -1',
    validation: '@NotNull (-1 = infinite)',
    description: 'Initial connect timeout, retry pause between reconnects, and maximum reconnect attempts.',
  },
  {
    id: 'yaml-nats-storage',
    scope: 'yaml',
    group: 'NATS Runtime Defaults',
    name: 'cvp.eventbus.nats.default-stream-storage-type',
    type: 'StorageType',
    defaultValue: 'File',
    validation: '@NotNull (File | Memory)',
    description: 'Default JetStream storage backend for auto-created streams and NATS KV bucket. Immutable once created.',
    productionTip: 'Use File in production for crash durability; Memory in fast Testcontainers integration tests.',
  },
  {
    id: 'yaml-nats-ackwait',
    scope: 'yaml',
    group: 'NATS Runtime Defaults',
    name: 'cvp.eventbus.nats.ack-wait',
    type: 'Duration',
    defaultValue: '30s',
    validation: '@NotNull',
    description: 'Default server wait window before redelivering unacknowledged durable messages.',
  },
  {
    id: 'yaml-nats-nakdelay',
    scope: 'yaml',
    group: 'NATS Runtime Defaults',
    name: 'cvp.eventbus.nats.nak-delay',
    type: 'Duration',
    defaultValue: '2s',
    validation: '@NotNull',
    description: 'Default delay passed to nakWithDelay(...) before JetStream redelivers a failed message.',
  },
  {
    id: 'yaml-nats-fetch',
    scope: 'yaml',
    group: 'NATS Runtime Defaults',
    name: 'cvp.eventbus.nats.fetch-timeout',
    type: 'Duration',
    defaultValue: '500ms',
    validation: '@NotNull',
    description: 'Maximum server wait per JetStream pull fetch cycle before returning an empty batch.',
  },
  {
    id: 'yaml-nats-batchwin',
    scope: 'yaml',
    group: 'NATS Runtime Defaults',
    name: 'cvp.eventbus.nats.batch-window',
    type: 'Duration',
    defaultValue: '50ms',
    validation: '@NotNull',
    description: 'Micro-batch accumulation window for non-durable Core NATS handlers with batchSize() > 1.',
  },
  {
    id: 'yaml-nats-heartbeat',
    scope: 'yaml',
    group: 'NATS Runtime Defaults',
    name: 'cvp.eventbus.nats.heartbeat-interval',
    type: 'Duration',
    defaultValue: '10s',
    validation: '@NotNull (auto-clamped <= ackWait/2)',
    description: 'Automatic inProgress() heartbeat period preventing premature ackWait expiry during slow batch processing.',
  },
  {
    id: 'yaml-nats-regen',
    scope: 'yaml',
    group: 'NATS Runtime Defaults',
    name: 'cvp.eventbus.nats.consumer-regen-backoff',
    type: 'Duration',
    defaultValue: '500ms',
    validation: '@NotNull',
    description: 'Backoff wait before self-healing re-provisioning if a durable JetStream consumer is externally deleted.',
  },
  {
    id: 'yaml-nats-drain',
    scope: 'yaml',
    group: 'NATS Runtime Defaults',
    name: 'cvp.eventbus.nats.shutdown-drain-timeout',
    type: 'Duration',
    defaultValue: '15s',
    validation: '@NotNull',
    description: 'Maximum graceful shutdown drain window in CvpEventBusV2Lifecycle before closing the NATS connection.',
    productionTip: 'Keep strictly below Kubernetes terminationGracePeriodSeconds (e.g. 15s drain vs 30s grace).',
  },

  // ---- CvpEventHandler Method Overrides ----
  {
    id: 'handler-type',
    scope: 'handler',
    group: 'Required Contract',
    name: 'handlerType()',
    type: 'CvpBrokerType',
    defaultValue: 'Required',
    validation: 'Non-null (CvpBrokerType.NATS)',
    description: 'Declares which broker consumer manager owns and binds this handler bean.',
  },
  {
    id: 'handler-subject',
    scope: 'handler',
    group: 'Required Contract',
    name: 'subject()',
    type: 'CvpEventBusSubject',
    defaultValue: 'Required',
    validation: 'Non-null via CvpEventBusSubjects',
    description: 'Logical subject to subscribe to. Automatically suffixed with .partition.<0..N-1> when numberOfPartitions() > 1.',
  },
  {
    id: 'handler-durable',
    scope: 'handler',
    group: 'Delivery Mode',
    name: 'isDurable()',
    type: 'boolean',
    defaultValue: 'false',
    validation: 'Optional override',
    description: 'true binds a JetStream Pull consumer (at-least-once + ack/nak + DLQ); false binds Core NATS (at-most-once).',
  },
  {
    id: 'handler-use-ce',
    scope: 'handler',
    group: 'Delivery Mode',
    name: 'useCloudEvent()',
    type: 'boolean',
    defaultValue: 'true',
    validation: 'Fail-fast: must override matching handle/handleRaw',
    description: 'true decodes messages into CloudEvent and invokes handle(List<CloudEvent>); false invokes handleRaw(List<RawEvent>).',
  },
  {
    id: 'handler-instances',
    scope: 'handler',
    group: 'Concurrency & Batching',
    name: 'numberOfInstances()',
    type: 'int',
    defaultValue: '1',
    validation: '>= 1',
    description: 'Concurrent Java 21 Virtual Thread workers spawned per partition. Non-durable handlers with > 1 auto-join a shared queue group.',
    productionTip: 'Keep 1 instance per partition when strict per-key ordering is required.',
  },
  {
    id: 'handler-batch',
    scope: 'handler',
    group: 'Concurrency & Batching',
    name: 'batchSize()',
    type: 'int',
    defaultValue: '1',
    validation: '>= 1',
    description: 'Maximum messages fetched per pull cycle (durable) or micro-batched per batchWindow (non-durable).',
  },
  {
    id: 'handler-delay',
    scope: 'handler',
    group: 'Concurrency & Batching',
    name: 'consumeDelay()',
    type: 'Duration',
    defaultValue: 'Duration.ZERO',
    validation: 'Non-null, >= 0',
    description: 'Optional pacing sleep between fetch cycles to protect rate-limited downstream dependencies.',
  },
  {
    id: 'handler-partitions',
    scope: 'handler',
    group: 'Partitioning',
    name: 'numberOfPartitions()',
    type: 'int',
    defaultValue: '1',
    validation: '>= 1',
    description: 'Creates dedicated consumers for <subject>.partition.0 through <subject>.partition.<N-1>.',
    productionTip: 'Must match the totalPartitions value passed by publishers to publishDurablePartitioned(...).',
  },
  {
    id: 'handler-maxdeliver',
    scope: 'handler',
    group: 'Reliability & Idempotency',
    name: 'maxDeliver()',
    type: 'int',
    defaultValue: '3',
    validation: '>= 1',
    description: 'Maximum delivery attempts registered on JetStream before routing persistently failing messages to <subject>.dlq + term().',
  },
  {
    id: 'handler-idem',
    scope: 'handler',
    group: 'Reliability & Idempotency',
    name: 'useIdempotencyStore() & idempotencyTtl()',
    type: 'boolean / Duration',
    defaultValue: 'false / 24h',
    validation: 'TTL must be > 0',
    description: 'Enables automatic two-phase ("0" in-progress -> "1" processed) deduplication scoped to this handler.',
  },
  {
    id: 'handler-customizer',
    scope: 'handler',
    group: 'Advanced Extension',
    name: 'configCustomizer()',
    type: 'CvpEventBusHandlerConfigCustomizer',
    defaultValue: 'null',
    validation: 'brokerType() must match handlerType()',
    description: 'Returns a CvpNatsHandlerConfigCustomizer.builder()...build() for native JetStream & loop tuning.',
  },

  // ---- CvpNatsHandlerConfigCustomizer ----
  {
    id: 'cc-stream',
    scope: 'consumer-customizer',
    group: 'Routing & Naming',
    name: 'streamName(String) & durableName(String)',
    type: 'String',
    defaultValue: 'Derived from subject & class name',
    validation: 'Non-blank if set',
    description: 'Pins the exact JetStream stream name and stable durable consumer name (-p<idx> appended automatically for partitions).',
    productionTip: 'Always set durableName explicitly in prod so renaming your Java handler class does not reset stream offset.',
  },
  {
    id: 'cc-dlq',
    scope: 'consumer-customizer',
    group: 'Routing & Naming',
    name: 'dlqSubject(CvpEventBusSubject)',
    type: 'CvpEventBusSubject',
    defaultValue: '<subject>.dlq',
    validation: 'Concrete subject (no wildcards)',
    description: 'Overrides the Dead-Letter Queue destination subject for poisoned or max-deliver exhausted messages.',
  },
  {
    id: 'cc-queue',
    scope: 'consumer-customizer',
    group: 'Routing & Naming',
    name: 'queueGroup(String)',
    type: 'String',
    defaultValue: 'cvp-q-<Handler>-<subject>',
    validation: 'Non-blank if set (non-durable only)',
    description: 'Explicit Core NATS load-balancing queue group name for fire-and-forget consumers.',
  },
  {
    id: 'cc-deliver',
    scope: 'consumer-customizer',
    group: 'JetStream Delivery',
    name: 'deliverPolicy / startSequence / startTime',
    type: 'DeliverPolicy / Long / ZonedDateTime',
    defaultValue: 'DeliverPolicy.All',
    validation: 'ByStartSequence requires startSequence>=1; ByStartTime requires startTime',
    description: 'Controls where a brand-new durable consumer starts reading (All, Last, New, ByStartSequence, ByStartTime, LastPerSubject).',
  },
  {
    id: 'cc-ack',
    scope: 'consumer-customizer',
    group: 'JetStream Delivery',
    name: 'ackWait / maxDeliver / maxAckPending / backOff',
    type: 'Duration / Integer / Long / List<Duration>',
    defaultValue: '30s / handler.maxDeliver() / auto / null',
    validation: 'All positive; AckPolicy.Explicit is strictly enforced',
    description: 'Tunes server redelivery timeouts, retry cap, in-flight concurrency ceiling, and graduated retry backoff steps.',
  },
  {
    id: 'cc-filters',
    scope: 'consumer-customizer',
    group: 'JetStream Filtering & Pull Limits',
    name: 'filterSubject / filterSubjects / maxBatch / maxBytes / maxExpires / maxPullWaiting',
    type: 'String / List<String> / Long / Duration',
    defaultValue: 'Resolved subject / server defaults',
    validation: 'All numeric & duration values must be positive',
    description: 'Supports NATS 2.10+ multi-subject filters and server-side pull batch caps.',
  },
  {
    id: 'cc-ha',
    scope: 'consumer-customizer',
    group: 'Cluster & Lifecycle',
    name: 'numReplicas / memStorage / inactiveThreshold / rateLimit / headersOnly / metadata',
    type: 'Integer / Boolean / Duration / Long / Map',
    defaultValue: 'Inherit stream / null',
    validation: 'numReplicas >= 1 (use odd 1, 3, 5 in clusters)',
    description: 'Configures Raft consumer replication, memory storage override, inactivity garbage collection, rate limits, and server tags.',
  },
  {
    id: 'cc-nats211',
    scope: 'consumer-customizer',
    group: 'NATS 2.11+ & Escape Hatch',
    name: 'pauseUntil / priorityPolicy + priorityGroups / nativeConsumerCustomizer',
    type: 'ZonedDateTime / PriorityPolicy / Consumer<Builder>',
    defaultValue: 'null',
    validation: 'priorityPolicy requires non-empty priorityGroups; AckPolicy.Explicit always re-enforced',
    description: 'Enables scheduled consumer pause, priority group routing, or direct jnats ConsumerConfiguration.Builder mutation.',
  },

  // ---- CvpNatsStreamConfigCustomizer & Initializer ----
  {
    id: 'sc-storage',
    scope: 'stream-customizer',
    group: 'Storage & Retention',
    name: 'storageType / retentionPolicy / discardPolicy / compressionOption',
    type: 'StorageType / RetentionPolicy / DiscardPolicy / CompressionOption',
    defaultValue: 'File / Limits / Old / None',
    validation: 'storageType & retentionPolicy are immutable on existing streams',
    description: 'Defines stream persistence medium, retention semantics (Limits, Interest, WorkQueue), eviction behavior, and S2 compression.',
    productionTip: 'Enable CompressionOption.S2 and StorageType.File for cost-efficient durable streams.',
  },
  {
    id: 'sc-limits',
    scope: 'stream-customizer',
    group: 'Capacity Limits',
    name: 'maxAge / maxBytes / maxMessages / maxMessagesPerSubject / maximumMessageSize / maxConsumers',
    type: 'Duration / Long / Integer',
    defaultValue: 'Unlimited (-1)',
    validation: 'maxAge >= 0',
    description: 'Prevents unbounded disk growth by bounding retention time, total bytes, message count, and attached consumers.',
  },
  {
    id: 'sc-ha',
    scope: 'stream-customizer',
    group: 'HA & Deduplication',
    name: 'replicas / duplicateWindow / placement / autoUpdate()',
    type: 'Integer / Duration / Placement / boolean',
    defaultValue: '1 / 2m / null / true',
    validation: 'replicas in [1..5]; duplicateWindow >= 0',
    description: 'Configures Raft replication, Nats-Msg-Id server-side dedup window, cluster tag placement, and safe in-place updates on startup.',
  },
  {
    id: 'sc-governance',
    scope: 'stream-customizer',
    group: 'Governance & Topology',
    name: 'allowDirect / denyDelete / denyPurge / allowRollup / sealed / mirror / sources / republish / subjectTransform / extraSubjects',
    type: 'Boolean / Mirror / List<Source> / Republish / SubjectTransform',
    defaultValue: 'Server defaults',
    validation: 'firstSequence >= 1; extraSubjects validated via NatsSubjectMapper',
    description: 'Advanced JetStream governance flags, direct reads, stream mirrors/aggregation, republishing, and subject transforms.',
  },
];

export const TROUBLESHOOTING_ROWS: TroubleshootingRow[] = [
  {
    symptom: 'CvpInvalidEventHandlerException: declares useCloudEvent()=true and MUST override handle(List<CloudEvent>)',
    cause: 'Handler kept default useCloudEvent()=true but implemented handleRaw(...) or omitted handle(...).',
    resolution: 'Override handle(List<CloudEvent>) for CloudEvents, or override useCloudEvent() { return false; } for RawEvent handlers.',
  },
  {
    symptom: 'CvpInvalidEventHandlerException: Durable NATS pull consumers require AckPolicy.Explicit',
    cause: 'CvpNatsHandlerConfigCustomizer configured AckPolicy.None or AckPolicy.All on a durable handler.',
    resolution: 'Remove ackPolicy(...) or explicitly set AckPolicy.Explicit so user-finalized ack/nak works safely.',
  },
  {
    symptom: 'CvpInvalidEventHandlerException: deliverSubject is push-consumer only',
    cause: 'Push-consumer fields (deliverSubject or deliverGroup) were set on a durable pull handler.',
    resolution: 'Remove push-only fields; durable consumers in cvp-eventbus-v2 use JetStream Pull semantics exclusively.',
  },
  {
    symptom: 'Events land directly on <subject>.dlq on delivery attempt #1',
    cause: 'Deserialization failed (CvpEventSerializationException), CloudEvent headers were missing, or handler threw CvpNonRetryableEventException.',
    resolution: 'Inspect cvp-dlq-reason header on the DLQ message and verify publisher cvp-content-mode and Protobuf/JSON schema alignment.',
  },
  {
    symptom: 'Duplicate processing across scaled Kubernetes pods',
    cause: 'cvp.eventbus.idempotency.type is still IN_MEMORY (isolated per JVM heap).',
    resolution: 'Set cvp.eventbus.idempotency.type=NATS_KV (or REDIS) or expose a CvpEventBusIdempotencyCustomStore bean.',
  },
  {
    symptom: 'Warning: ignoring immutable change to StorageType on startup',
    cause: 'An existing JetStream stream was previously created with Memory (or File) and initializer now requests the opposite.',
    resolution: 'Keep storageType consistent with the existing stream, or migrate/recreate the stream during a planned maintenance window.',
  },
  {
    symptom: 'IllegalArgumentException: Wildcard token is not allowed for NATS publish destination',
    cause: 'A subject containing * or > was passed to CvpEventPublisher.',
    resolution: 'Use wildcard subjects only for stream initializers and subscriptions; publish only to concrete subjects.',
  },
  {
    symptom: 'Healthy sibling messages landed in <subject>.dlq alongside one bad message',
    cause: 'CvpNonRetryableEventException or CvpEventSerializationException was thrown inside a multi-event handle() / handleRaw() batch.',
    resolution: 'Catch per-item errors inside the loop, durably record/alert on the bad item, and return the healthy subset list instead of throwing for the whole batch.',
  },
  {
    symptom: 'Async durable publish fails with CompletionException wrapping CvpEventBusException',
    cause: 'Broker I/O or JetStream API error occurred during publishDurableAsync(...) / publishRawDurableAsync(...).',
    resolution: 'Handle errors in .whenComplete(...) or .exceptionally(...) and inspect error.getCause() for the underlying CvpEventBusException.',
  },
];

export const PRODUCTION_READINESS_CHECKLIST: ReadinessCheckItem[] = [
  {
    id: 'prod-source',
    category: 'Identity & Connectivity',
    title: 'Set unique CloudEvents source URI & NATS connection name',
    detail: 'Configure cvp.eventbus.cloudevents.source=urn:convpack:<service> and cvp.eventbus.nats.connection-name=<service>-eventbus-v2.',
  },
  {
    id: 'prod-cluster',
    category: 'Identity & Connectivity',
    title: 'List all NATS cluster URLs with auth via secrets',
    detail: 'Configure all seed URLs under cvp.eventbus.nats.servers, keep max-reconnects: -1, and supply token or username/password via env vars.',
  },
  {
    id: 'prod-stream',
    category: 'Durability & Topology',
    title: 'Declare explicit CvpEventBusDurableStreamInitializer beans',
    detail: 'Set StorageType.File, replicas(3), bounded maxAge/maxBytes, duplicateWindow, and CompressionOption.S2.',
  },
  {
    id: 'prod-durable-name',
    category: 'Durability & Topology',
    title: 'Pin explicit durableName(...) on critical handlers',
    detail: 'Prevent Java class renames from accidentally creating a brand-new JetStream durable consumer cursor.',
  },
  {
    id: 'prod-idempotency',
    category: 'Reliability & DLQ',
    title: 'Switch idempotency backend off IN_MEMORY',
    detail: 'Use NATS_KV, REDIS, or CvpEventBusIdempotencyCustomStore for any handler with useIdempotencyStore()=true.',
  },
  {
    id: 'prod-partitions',
    category: 'Reliability & DLQ',
    title: 'Verify publisher totalPartitions == consumer numberOfPartitions()',
    detail: 'Mismatched partition counts cause orphaned partition subjects with no bound consumer.',
  },
  {
    id: 'prod-dlq-mdc',
    category: 'Observability & Ops',
    title: 'Monitor <subject>.dlq & add MDC fields to log pattern',
    detail: 'Alert on DLQ growth and log %X{ce_id}, %X{correlationid}, and %X{traceparent} in Logback.',
  },
  {
    id: 'prod-drain',
    category: 'Observability & Ops',
    title: 'Align shutdown-drain-timeout below Kubernetes grace period',
    detail: 'Set cvp.eventbus.nats.shutdown-drain-timeout (e.g. 15s) lower than pod terminationGracePeriodSeconds (e.g. 30s).',
  },
];

export function filterConfigOptions(
  scope: ConfigScope,
  query: string
): ConfigOptionItem[] {
  const normalized = query.trim().toLowerCase();
  return CONFIG_OPTIONS_CATALOG.filter((item) => {
    if (scope !== 'all' && item.scope !== scope) {
      return false;
    }
    if (!normalized) {
      return true;
    }
    return (
      item.name.toLowerCase().includes(normalized) ||
      item.group.toLowerCase().includes(normalized) ||
      item.type.toLowerCase().includes(normalized) ||
      item.defaultValue.toLowerCase().includes(normalized) ||
      item.description.toLowerCase().includes(normalized) ||
      (item.productionTip?.toLowerCase().includes(normalized) ?? false)
    );
  });
}

export function buildGuideRecipes(
  payloadStyle: PayloadStyle,
  deliveryStyle: DeliveryStyle
): GuideRecipe[] {
  const isDurable = deliveryStyle === 'DURABLE';
  const isRaw = payloadStyle === 'RAW';
  const isProto = payloadStyle === 'PROTOBUF';

  const publishCall = isRaw
    ? isDurable
      ? `RawEvent raw = new RawEvent(UUID.randomUUID().toString(), payloadBytes);\nreturn publisher.publishRawDurable(OrderSubjects.ORDER_CREATED, raw);`
      : `RawEvent raw = new RawEvent(UUID.randomUUID().toString(), payloadBytes);\nreturn publisher.publishRaw(OrderSubjects.ORDER_CREATED, raw);`
    : isProto
      ? isDurable
        ? `return publisher.publishDurable(\n        OrderSubjects.ORDER_CREATED,\n        "com.convpack.order.created.v1",\n        orderCreatedProto\n);`
        : `return publisher.publish(\n        OrderSubjects.ORDER_CREATED,\n        "com.convpack.order.created.v1",\n        orderCreatedProto\n);`
      : isDurable
        ? `OrderCreatedDto dto = new OrderCreatedDto("ORD-1001", "CUST-42", 19900L, "USD");\nreturn publisher.publishDurable(\n        OrderSubjects.ORDER_CREATED,\n        "com.convpack.order.created.v1",\n        dto\n);`
        : `OrderCreatedDto dto = new OrderCreatedDto("ORD-1001", "CUST-42", 19900L, "USD");\nreturn publisher.publish(\n        OrderSubjects.ORDER_CREATED,\n        "com.convpack.order.created.v1",\n        dto\n);`;

  const handlerSnippet = isRaw
    ? `@Component
public class TelemetryRawHandler implements CvpEventHandler {

    @Override public CvpBrokerType handlerType() { return CvpBrokerType.NATS; }
    @Override public CvpEventBusSubject subject() { return CvpEventBusSubjects.from("cvp.telemetry.raw"); }
    @Override public boolean isDurable() { return ${isDurable}; }
    @Override public boolean useCloudEvent() { return false; }
    @Override public int batchSize() { return 50; }
    @Override public boolean useIdempotencyStore() { return ${isDurable}; }

    @Override
    public List<RawEvent> handleRaw(List<RawEvent> events) {
        for (RawEvent raw : events) {
            // eventId resolved from x-cvp-event-id -> Nats-Msg-Id -> ce-id -> stream-seq
            ingestRawBytes(raw.eventId(), raw.data());
        }
        return null; // ACK entire batch
    }
}`
    : `@Component
public class OrderCreatedHandler implements CvpEventHandler {

    private final EventSerializer serializer;

    public OrderCreatedHandler(EventSerializer serializer) {
        this.serializer = serializer;
    }

    @Override public CvpBrokerType handlerType() { return CvpBrokerType.NATS; }
    @Override public CvpEventBusSubject subject() { return OrderSubjects.ORDER_CREATED; }
    @Override public boolean isDurable() { return ${isDurable}; }
    @Override public int batchSize() { return ${isDurable ? 20 : 10}; }
    @Override public int numberOfInstances() { return ${isDurable ? 2 : 2}; }
    @Override public boolean useIdempotencyStore() { return ${isDurable}; }

    @Override
    public List<CloudEvent> handle(List<CloudEvent> events) {
        List<CloudEvent> succeeded = new ArrayList<>(events.size());
        for (CloudEvent event : events) {
            ${
              isProto
                ? 'OrderCreatedEvent order = serializer.deserializeData(event, OrderCreatedEvent.class);\n            if (processOrder(order.getOrderId(), order.getTotalAmountCents())) {'
                : 'OrderCreatedDto order = serializer.deserializeData(event, OrderCreatedDto.class);\n            if (processOrder(order.orderId(), order.totalAmountCents())) {'
            }
                succeeded.add(event);
            }
        }
        // null -> ACK all | List.of() -> NAK all | subset -> partial ACK/NAK
        return ${isDurable ? 'succeeded' : 'null'};
    }
}`;

  return [
    {
      id: 'quickstart',
      stepNumber: '01',
      title: 'Setup & Quick Start',
      summary: 'Add the single Maven artifact, configure application.yaml, and let Spring Boot auto-wire NATS, serializers, and lifecycle orchestration.',
      developerWhy: 'Eliminates manual Connection, JetStreamManagement, and serializer wiring while keeping every bean overridable via @ConditionalOnMissingBean.',
      keyTakeaways: [
        'Requires Java 21+, Spring Boot 4.1.1+, and NATS 2.10+ with JetStream (-js).',
        'Includes cvp-proto, CloudEvents v1.0 (Jackson 3 + Protobuf 4), and official io.nats:jnats.',
        'Property binding uses cvp.eventbus.cloudevents.cvp-content-mode (BINARY or STRUCTURED).',
      ],
      blocks: [
        {
          filename: 'pom.xml',
          language: 'xml',
          code: `<dependencies>
    <dependency>
        <groupId>com.convpack</groupId>
        <artifactId>cvp-eventbus-v2</artifactId>
    </dependency>

    <!-- Optional: only needed if cvp.eventbus.idempotency.type=REDIS -->
    <!--
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-redis</artifactId>
    </dependency>
    -->
</dependencies>`,
        },
        {
          filename: 'application.yaml',
          language: 'yaml',
          code: `cvp:
  eventbus:
    enabled: true
    cloudevents:
      source: urn:convpack:order-service
      cvp-content-mode: BINARY
    idempotency:
      type: ${isDurable ? 'NATS_KV' : 'IN_MEMORY'}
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
      shutdown-drain-timeout: 15s`,
        },
      ],
    },
    {
      id: 'subjects',
      stepNumber: '02',
      title: 'Subjects & Partitioning',
      summary: 'Construct type-safe, validated subjects via CvpEventBusSubjects and route ordered keys deterministically across partitions.',
      developerWhy: 'CvpEventBusSubject has a package-private constructor so malformed strings, stray whitespace, or accidental wildcard publishes fail fast.',
      keyTakeaways: [
        'Group domain prefixes in an enum implementing CvpEventBusSubjectPrefix.',
        'Partitioned subjects follow <original_subject>.partition.<0..N-1> automatically.',
        'DLQ subjects follow <original_subject>.dlq (wildcards sanitized to "wildcard").',
      ],
      blocks: [
        {
          filename: 'OrderSubjects.java',
          language: 'java',
          code: `public enum OrderSubjectPrefix implements CvpEventBusSubjectPrefix {
    ORDERS("cvp.orders");

    private final String prefix;
    OrderSubjectPrefix(String prefix) { this.prefix = prefix; }

    @Override
    public String prefix() { return prefix; }
}

public final class OrderSubjects {
    private OrderSubjects() {}

    // "cvp.orders.created"
    public static final CvpEventBusSubject ORDER_CREATED = CvpEventBusSubjects.buildFrom(
            OrderSubjectPrefix.ORDERS,
            CvpEventBusSubjects.from("created")
    );

    // "cvp.orders.>" — used in CvpEventBusDurableStreamInitializer
    public static final CvpEventBusSubject ALL_ORDERS = CvpEventBusSubjects.buildFrom(
            OrderSubjectPrefix.ORDERS,
            CvpEventBusSubjects.from(">")
    );
}`,
        },
      ],
    },
    {
      id: 'publishing',
      stepNumber: '03',
      title: 'Publishing Events',
      summary: `Publish ${payloadStyle} payloads in ${isDurable ? 'Durable JetStream (at-least-once)' : 'Fire-and-Forget Core NATS (at-most-once)'} mode with optional tracing extensions and partitioned routing.`,
      developerWhy: 'CompositeEventSerializer auto-selects ProtobufEventSerializer for Message/MessageLite and JsonEventSerializer for Java records/POJOs, setting datacontenttype and dataschema automatically.',
      keyTakeaways: [
        'Inject CvpEventPublisher (thread-safe) and optionally CvpCloudEventFactory for custom extensions.',
        'Extension keys must match CloudEvents v1.0 rule: [a-z0-9]{1,20} (correlationid, traceparent, tenantid).',
        'Use publishDurablePartitioned(base, key, totalPartitions, ...) to match consumer numberOfPartitions().',
      ],
      blocks: [
        {
          filename: 'OrderPublishingService.java',
          language: 'java',
          code: `@Service
public class OrderPublishingService {

    private final CvpEventPublisher publisher;
    private final CvpCloudEventFactory eventFactory;

    public OrderPublishingService(CvpEventPublisher publisher, CvpCloudEventFactory eventFactory) {
        this.publisher = publisher;
        this.eventFactory = eventFactory;
    }

    public PublishResult emitStandard(${isRaw ? 'byte[] payloadBytes' : isProto ? 'OrderCreatedEvent orderCreatedProto' : ''}) {
        ${publishCall}
    }

    public PublishResult emitPartitionedWithTracing(
            OrderCreatedEvent payload,
            String correlationId,
            String traceparent
    ) {
        CloudEvent event = eventFactory.create(
                "com.convpack.order.created.v1",
                payload.getOrderId(),
                payload,
                Map.of(
                        CvpCloudEventFactory.EXT_CORRELATION_ID, correlationId,
                        CvpCloudEventFactory.EXT_TRACEPARENT, traceparent
                )
        );
        // Routes deterministically to cvp.orders.created.partition.<0..3>
        return publisher.publishDurablePartitioned(
                OrderSubjects.ORDER_CREATED,
                payload.getOrderId(),
                4,
                event
        );
    }
}`,
        },
      ],
    },
    {
      id: 'consuming',
      stepNumber: '04',
      title: 'Handlers & Ack/Nak',
      summary: `Implement CvpEventHandler as a Spring @Component for ${payloadStyle} (${isDurable ? 'Durable JetStream' : 'Fire-and-Forget Core NATS'}) processing.`,
      developerWhy: 'You declare what you want via default methods—no consumer loops, no thread pools, no manual inProgress() heartbeat timers.',
      keyTakeaways: [
        'Return null -> ACK entire batch; return List.of() -> NAK entire batch; return subset -> partial ACK/NAK.',
        'HandlerContractValidator fails fast at startup if handle/handleRaw does not match useCloudEvent().',
        'Inject EventSerializer to decode CloudEventData into Protobuf messages or Java records.',
      ],
      blocks: [
        {
          filename: isRaw ? 'TelemetryRawHandler.java' : 'OrderCreatedHandler.java',
          language: 'java',
          code: handlerSnippet,
        },
      ],
    },
    {
      id: 'customizers',
      stepNumber: '05',
      title: 'Streams & Customizers',
      summary: 'Provision JetStream streams declaratively in Phase 1 and tune native ConsumerConfiguration per handler in Phase 2.',
      developerWhy: 'Eliminates brittle manual CLI stream creation while guaranteeing wildcard-aware subject auto-merge and immutable StorageType safety.',
      keyTakeaways: [
        'CvpEventBusDurableStreamInitializer runs in Phase 1 before any consumer manager starts.',
        'Pin durableName(...) in CvpNatsHandlerConfigCustomizer so class refactors keep the same cursor.',
        'AckPolicy.Explicit is always enforced on durable pull consumers; push-only fields are rejected.',
      ],
      blocks: [
        {
          filename: 'OrdersStreamInitializer.java',
          language: 'java',
          code: `@Component
public class OrdersStreamInitializer implements CvpEventBusDurableStreamInitializer {

    @Override public CvpBrokerType brokerType() { return CvpBrokerType.NATS; }
    @Override public String streamName() { return "CVP_ORDERS"; }
    @Override public List<CvpEventBusSubject> subjects() { return List.of(OrderSubjects.ALL_ORDERS); }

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
}`,
        },
        {
          filename: 'HandlerCustomizerSnippet.java',
          language: 'java',
          code: `@Override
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
}`,
        },
      ],
    },
    {
      id: 'idempotency',
      stepNumber: '06',
      title: 'Two-Phase Idempotency',
      summary: 'Prevent duplicate side effects across redeliveries and pod restarts using "0" (in-progress) -> "1" (processed) state transitions.',
      developerWhy: 'Unlike naive set-if-absent locks that break retries after crashes, two-phase tracking lets unfinished ("0") attempts retry cleanly while skipping finalized ("1") duplicates.',
      keyTakeaways: [
        'Precedence: CvpEventBusIdempotencyCustomStore bean > REDIS/NATS_KV > IN_MEMORY.',
        'Keys are scoped per handler (<sanitizedScope>.<sanitizedEventId>) so multiple handlers on one subject never collide.',
        'Only user-acknowledged events are promoted to "1"; failed or omitted items remain "0".',
      ],
      blocks: [
        {
          filename: 'PostgresIdempotencyStore.java',
          language: 'java',
          code: `@Component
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
}`,
        },
      ],
    },
    {
      id: 'errors-dlq',
      stepNumber: '07',
      title: 'Error Handling, Cvp*Exception & DLQ',
      summary: 'Separate transient retryable failures (with optional retryDelay) from permanent poison pills, and isolate failing items inside multi-event batches.',
      developerWhy: 'Cvp*Exception defines a shared contract across all brokers while NATS JetStream enforces exact ack/nak/retryDelay/DLQ semantics (and Core NATS logs and drops).',
      keyTakeaways: [
        'CvpEventSerializationException extends CvpNonRetryableEventException -> immediate DLQ + term() (zero retries).',
        'CvpRetryableEventException#retryDelay() is honored on JetStream via nakWithDelay(delay) up to maxDeliver (default 3).',
        'Throwing inside a batch handler affects every pending item in the batch — return a subset list for per-item isolation.',
        deliveryStyle === 'DURABLE'
          ? 'Durable JetStream leaves idempotency keys at "0" on exception paths so replays remain eligible.'
          : 'Non-durable Core NATS catches all RuntimeException/Cvp*Exception subclasses, logs at ERROR, and drops (no retry, no DLQ).',
      ],
      blocks: [
        {
          filename: 'ErrorHandlingPattern.java',
          language: 'java',
          code: `@Override
public List<CloudEvent> handle(List<CloudEvent> events) {
    // Single-event handler: throwing targets only this event
    if (events.size() == 1) {
        OrderCreatedEvent order = serializer.deserializeData(events.getFirst(), OrderCreatedEvent.class);
        if (order.getOrderId().isBlank()) {
            // Permanent poison pill -> routes to <subject>.dlq and calls term() immediately
            throw new CvpNonRetryableEventException("Missing required order_id");
        }
        try {
            paymentGateway.authorize(order);
            return null; // ACK
        } catch (RateLimitedException ex) {
            // Honors custom retryDelay on JetStream (ignored on Core NATS non-durable)
            throw new CvpRetryableEventException("Gateway rate-limited", ex, Duration.ofSeconds(15));
        }
    }

    // Multi-event batch: catch per item so one bad event never poisons healthy siblings
    List<CloudEvent> acked = new ArrayList<>(events.size());
    for (CloudEvent event : events) {
        try {
            OrderCreatedEvent order = serializer.deserializeData(event, OrderCreatedEvent.class);
            paymentGateway.authorize(order);
            acked.add(event);
        } catch (CvpEventSerializationException ex) {
            poisonEventRecorder.recordAndAlert(event, ex);
            acked.add(event); // ACK only after safely capturing the malformed event
        } catch (TransientNetworkException ex) {
            // Omit from 'acked' so earlier healthy events ACK while this item NAKs
        }
    }
    return acked;
}`,
        },
        {
          filename: 'PublisherExceptionHandling.java',
          language: 'java',
          code: `public void emitOrderSafely(OrderCreatedEvent payload) {
    try {
        publisher.publishDurable(OrderSubjects.ORDER_CREATED, "com.convpack.order.created.v1", payload);
    } catch (CvpEventSerializationException ex) {
        // Encode bug (non-retryable): fix schema/payload rather than retrying blindly
        log.error("Serialization failed: {}", ex.getMessage(), ex);
        throw ex;
    } catch (CvpEventBusException ex) {
        // Broker/JetStream I/O error: persist to outbox or retry upstream
        log.warn("Durable publish failed", ex);
        throw ex;
    }
}

public CompletableFuture<PublishResult> emitOrderAsync(OrderCreatedEvent payload) {
    return publisher.publishDurableAsync(OrderSubjects.ORDER_CREATED, "com.convpack.order.created.v1", payload)
            .whenComplete((ack, error) -> {
                if (error != null) {
                    // Async broker failures arrive wrapped in CvpEventBusException
                    log.error("Async durable publish failed: {}", error.getMessage(), error);
                }
            });
}`,
        },
      ],
    },
    {
      id: 'testing',
      stepNumber: '08',
      title: 'Unit & Testcontainers Tests',
      summary: 'Verify handler contracts in milliseconds with HandlerContractValidator and run real JetStream flows with nats:2.10-alpine.',
      developerWhy: 'Catches misconfigured customizers, partition mismatches, and DLQ regressions in CI before staging.',
      keyTakeaways: [
        'Call HandlerContractValidator.validate(handler) in every handler unit test.',
        'Use GenericContainer<>("nats:2.10-alpine").withCommand("-js") with StorageType.Memory for fast ITs.',
        'Disable messaging cleanly in slice tests using cvp.eventbus.enabled=false.',
      ],
      blocks: [
        {
          filename: 'OrderEventFlowIT.java',
          language: 'java',
          code: `@SpringBootTest
@Testcontainers(disabledWithoutDocker = true)
class OrderEventFlowIT {

    @Container
    static final GenericContainer<?> NATS = new GenericContainer<>("nats:2.10-alpine")
            .withCommand("-js")
            .withExposedPorts(4222);

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("cvp.eventbus.nats.servers[0]",
                () -> "nats://" + NATS.getHost() + ":" + NATS.getMappedPort(4222));
        registry.add("cvp.eventbus.nats.default-stream-storage-type", () -> "Memory");
        registry.add("cvp.eventbus.idempotency.type", () -> "NATS_KV");
    }

    @Autowired
    CvpEventPublisher publisher;

    @Test
    void publishesAndConfirmsDurably() {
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
}`,
        },
      ],
    },
  ];
}
