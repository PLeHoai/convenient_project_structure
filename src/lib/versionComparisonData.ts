export type ComparisonCategory =
  | 'all'
  | 'architecture'
  | 'abstraction'
  | 'organization'
  | 'dev-ux'
  | 'reliability'
  | 'config-deps';

export interface ComparisonCategoryMeta {
  id: ComparisonCategory;
  label: string;
}

export interface ComparisonRow {
  id: string;
  category: Exclude<ComparisonCategory, 'all'>;
  dimension: string;
  v1: string;
  v2: string;
  advantage: 'v1' | 'v2' | 'equal';
  note: string;
}

export interface SideBySideSnippet {
  id: string;
  title: string;
  summary: string;
  v1Label: string;
  v1Code: string;
  v2Label: string;
  v2Code: string;
}

export interface DecisionFactor {
  id: string;
  label: string;
  description: string;
  favors: 'v1' | 'v2';
  weight: number;
}

export interface VersionRecommendation {
  recommended: 'v1' | 'v2' | 'either';
  headline: string;
  rationale: string;
  v1Score: number;
  v2Score: number;
}

export interface MigrationStep {
  order: number;
  title: string;
  detail: string;
}

export const COMPARISON_CATEGORIES: ComparisonCategoryMeta[] = [
  { id: 'all', label: 'All Dimensions' },
  { id: 'architecture', label: 'Architecture' },
  { id: 'abstraction', label: 'Abstraction & API' },
  { id: 'organization', label: 'Organization' },
  { id: 'dev-ux', label: 'Developer UX' },
  { id: 'reliability', label: 'Reliability & Ops' },
  { id: 'config-deps', label: 'Config & Deps' },
];

export const DECISION_FACTORS: DecisionFactor[] = [
  {
    id: 'batch',
    label: 'Batch consumption & partial ACK/NAK',
    description: 'High-throughput list processing or strict-order whole-batch retries.',
    favors: 'v2',
    weight: 3,
  },
  {
    id: 'idempotency',
    label: 'Built-in idempotency deduplication',
    description: 'Two-phase "0" -> "1" tracking with InMemory, NATS KV, Redis, or custom store.',
    favors: 'v2',
    weight: 3,
  },
  {
    id: 'partitioning',
    label: 'Deterministic subject partitioning',
    description: 'Ordered <subject>.partition.<index> routing across scaled workers.',
    favors: 'v2',
    weight: 2,
  },
  {
    id: 'raw-binary',
    label: 'Non-CloudEvents raw binary payloads',
    description: 'Byte arrays + eventId header with zero CloudEvents envelope overhead.',
    favors: 'v2',
    weight: 2,
  },
  {
    id: 'ops-resilience',
    label: 'Auto heartbeats, maxDeliver DLQ & self-healing',
    description: 'Managed inProgress timers, DLQ headers, and consumer regeneration.',
    favors: 'v2',
    weight: 3,
  },
  {
    id: 'typed-single',
    label: 'Single-event typed handler ergonomics',
    description: 'Automatic injection of (CloudEvent, T payload) via TypedCvpEventHandler<T>.',
    favors: 'v1',
    weight: 2,
  },
  {
    id: 'ack-context',
    label: 'Imperative per-message AckContext',
    description: 'Direct ack(), nack(delay), inProgress(), and term() inside handler code.',
    favors: 'v1',
    weight: 2,
  },
  {
    id: 'console-bus',
    label: 'Broker-free in-JVM CONSOLE bus',
    description: 'Run local pub/sub smoke tests without starting a NATS server.',
    favors: 'v1',
    weight: 3,
  },
];

export function recommendVersion(selectedFactorIds: string[]): VersionRecommendation {
  const selected = new Set(selectedFactorIds);
  let v1Score = 0;
  let v2Score = 0;

  for (const factor of DECISION_FACTORS) {
    if (!selected.has(factor.id)) continue;
    if (factor.favors === 'v1') {
      v1Score += factor.weight;
    } else {
      v2Score += factor.weight;
    }
  }

  if (v1Score === 0 && v2Score === 0) {
    return {
      recommended: 'v2',
      headline: 'Default recommendation: cvp-eventbus-v2 for new NATS.io services',
      rationale:
        'Select your team priorities above to tailor this guidance. Without specific v1 constraints, v2 offers stronger operational defaults (heartbeats, maxDeliver DLQ, self-healing, and idempotency).',
      v1Score,
      v2Score,
    };
  }

  if (v2Score > v1Score) {
    return {
      recommended: 'v2',
      headline: 'Recommended: cvp-eventbus-v2',
      rationale:
        v1Score > 0
          ? 'Your priorities lean toward v2 operational reliability and batch capabilities, though you will trade off v1 conveniences like TypedCvpEventHandler<T> or ConsoleEventBus.'
          : 'Every selected priority is natively built into cvp-eventbus-v2 with fail-fast startup validation.',
      v1Score,
      v2Score,
    };
  }

  if (v1Score > v2Score) {
    return {
      recommended: 'v1',
      headline: 'Recommended: cvp-eventbus (v1)',
      rationale:
        v2Score > 0
          ? 'Your priorities favor v1 ergonomics (single-event typed handlers, AckContext, or in-JVM CONSOLE bus). Note that idempotency, auto heartbeats, and maxDeliver DLQ must be managed by your service.'
          : 'cvp-eventbus (v1) matches all selected ergonomics with zero batch-loop boilerplate.',
      v1Score,
      v2Score,
    };
  }

  return {
    recommended: 'either',
    headline: 'Balanced trade-off: weigh ops guarantees vs. handler style',
    rationale:
      'Your selected priorities split evenly between v1 ergonomics and v2 reliability. Prefer v2 if the service handles production JetStream durability; prefer v1 if local CONSOLE runs and single-event AckContext matter most.',
    v1Score,
    v2Score,
  };
}

export const COMPARISON_ROWS: ComparisonRow[] = [
  {
    id: 'arch-style',
    category: 'architecture',
    dimension: 'Design Style',
    v1: 'Single-event dispatcher + unified broker container',
    v2: 'Declarative batch consumer + specialized manager lifecycle',
    advantage: 'v2',
    note: 'Separates Core and JetStream runtime policies cleanly.',
  },
  {
    id: 'arch-containers',
    category: 'architecture',
    dimension: 'NATS Consumer Runtime',
    v1: 'Single NatsEventConsumerContainer for Core + JetStream',
    v2: 'Split NatsDurableEventConsumerManager + NatsNonDurableEventConsumerManager',
    advantage: 'v2',
    note: 'Dedicated Pull-loop and Core micro-batch implementations.',
  },
  {
    id: 'arch-startup',
    category: 'architecture',
    dimension: 'Startup Orchestration',
    v1: 'Inline stream provisioning during startDurableConsumer',
    v2: 'Two-phase lifecycle: Stream initializers -> contract validation -> managers',
    advantage: 'v2',
    note: 'Eliminates race conditions between streams and consumers.',
  },
  {
    id: 'arch-wildcard',
    category: 'architecture',
    dimension: 'Stream Subject Merging',
    v1: 'Set union of resolvedDestination and dlqDestination',
    v2: 'Wildcard-aware discovery merging only uncovered .partition / .dlq subjects',
    advantage: 'v2',
    note: 'Prevents JetStream subject-overlap errors.',
  },
  {
    id: 'arch-validation',
    category: 'architecture',
    dimension: 'Startup Contract Validation',
    v1: 'Runtime check when applying customizer (EventBusException)',
    v2: 'Dedicated HandlerContractValidator (CvpInvalidEventHandlerException)',
    advantage: 'v2',
    note: 'Catches missing handle/handleRaw overrides and broker mismatches immediately.',
  },
  {
    id: 'abs-handlers',
    category: 'abstraction',
    dimension: 'Handler Interfaces',
    v1: '4 interfaces (CvpEventHandler, DurableCvpEventHandler, TypedCvpEventHandler<T>, DurableTypedCvpEventHandler<T>)',
    v2: '1 unified declarative CvpEventHandler with default methods',
    advantage: 'equal',
    note: 'v1 optimizes single-event typed callbacks; v2 optimizes unified batch config.',
  },
  {
    id: 'abs-payload',
    category: 'abstraction',
    dimension: 'Typed Deserialization',
    v1: 'Automatic via EventHandlerDispatcher for Typed* handlers',
    v2: 'Explicit inside handle() via EventSerializer#deserializeData',
    advantage: 'v1',
    note: 'Explicit decoding in v2 enables per-item try/catch and partial batch ACKs.',
  },
  {
    id: 'abs-ack',
    category: 'abstraction',
    dimension: 'Ack / Nak Control Model',
    v1: 'Imperative AckContext (ack, nack, inProgress, term; auto-ack on return)',
    v2: 'Declarative batch return (null = ACK all, List.of() = NAK all, subset = partial)',
    advantage: 'equal',
    note: 'Pick imperative per-message control (v1) vs. batch-level decisions (v2).',
  },
  {
    id: 'abs-subjects',
    category: 'abstraction',
    dimension: 'Subject Construction',
    v1: 'Open @FunctionalInterface (lambdas, enums, SimpleEventBusSubject)',
    v2: 'Closed constructor — must use CvpEventBusSubjects factory',
    advantage: 'v2',
    note: 'Prevents unvalidated strings leaking into partitioning and DLQ subjects.',
  },
  {
    id: 'abs-publisher',
    category: 'abstraction',
    dimension: 'Publisher Surface',
    v1: '8 CloudEvent methods (sync/async, fire-and-forget/durable)',
    v2: '8 CloudEvent + 4 RawEvent + 4 partitioned helpers (16 methods)',
    advantage: 'v2',
    note: 'Adds raw binary and deterministic partition key routing.',
  },
  {
    id: 'abs-raw',
    category: 'abstraction',
    dimension: 'Wire Formats',
    v1: 'CloudEvents v1.0 only (BINARY / STRUCTURED)',
    v2: 'CloudEvents v1.0 + zero-envelope RawEvent mode (x-cvp-event-id)',
    advantage: 'v2',
    note: 'Supports high-volume legacy or telemetry binary streams.',
  },
  {
    id: 'abs-exceptions',
    category: 'abstraction',
    dimension: 'Exception Classes',
    v1: '4 unprefixed classes (EventBusException, RetryableEventException, NonRetryableEventException, EventSerializationException)',
    v2: '5 Cvp-prefixed classes (+ CvpInvalidEventHandlerException)',
    advantage: 'v2',
    note: 'Cvp prefix eliminates ambiguity in stack traces and IDE imports.',
  },
  {
    id: 'org-package',
    category: 'organization',
    dimension: 'Root Package & Files',
    v1: 'com.convpack.eventbus (42 main / 5 test Java files)',
    v2: 'com.convpack.eventbus.v2 (45 main / 8 test Java files)',
    advantage: 'equal',
    note: 'Both versions coexist cleanly in the same multi-module repo.',
  },
  {
    id: 'org-packages',
    category: 'organization',
    dimension: 'Dedicated Feature Packages',
    v1: 'Has dispatch/, broker.console/, broker.kafka/ (config/mapper only)',
    v2: 'Replaces dispatch with idempotency/ and validation/; removes partial broker packages',
    advantage: 'v2',
    note: 'v2 keeps CvpBrokerType.KAFKA and RABBITMQ as clean future placeholders.',
  },
  {
    id: 'org-brokers',
    category: 'organization',
    dimension: 'Shipped Broker Adapters',
    v1: 'NATS (runtime), CONSOLE (in-JVM), Kafka (config/mapper preview only)',
    v2: 'NATS (Core + JetStream + KV); KAFKA & RABBITMQ planned',
    advantage: 'equal',
    note: 'Choose v1 if an in-JVM CONSOLE bus is required for local runs.',
  },
  {
    id: 'ux-customizer',
    category: 'dev-ux',
    dimension: 'Handler Customizer Requirement',
    v1: 'Required (null throws EventBusException in NatsEventConsumerContainer)',
    v2: 'Optional (return null to inherit convention defaults)',
    advantage: 'v2',
    note: 'Less boilerplate for standard consumers in v2.',
  },
  {
    id: 'ux-stream-init',
    category: 'dev-ux',
    dimension: 'Declarative Stream Setup',
    v1: 'No stream initializer interface (basic auto-provision only)',
    v2: 'CvpEventBusDurableStreamInitializer + CvpNatsStreamConfigCustomizer',
    advantage: 'v2',
    note: 'Exposes full jnats 2.27 stream builder options (retention, S2 compression, replicas).',
  },
  {
    id: 'ux-local-dev',
    category: 'dev-ux',
    dimension: 'Broker-Free Local Testing',
    v1: 'Built-in ConsoleEventBus with SLF4J logging',
    v2: 'No CONSOLE adapter — use Testcontainers NATS (-js) or mocks',
    advantage: 'v1',
    note: 'v1 lowers friction for quick local smoke tests.',
  },
  {
    id: 'rel-heartbeat',
    category: 'reliability',
    dimension: 'inProgress() Heartbeats',
    v1: 'Manual — handler invokes ack.inProgress()',
    v2: 'Automatic background scheduler at heartbeat-interval (10s default)',
    advantage: 'v2',
    note: 'Prevents unintended JetStream redelivery during slow batches.',
  },
  {
    id: 'rel-dlq',
    category: 'reliability',
    dimension: 'Max Deliveries -> DLQ',
    v1: 'DLQ on NonRetryableEventException; no automatic maxDeliver DLQ publish on retries',
    v2: 'Auto-routes poison pills AND exhausted maxDeliver (3) to <subject>.dlq with headers',
    advantage: 'v2',
    note: 'Adds cvp-dlq-reason, cvp-dlq-original-subject, and cvp-dlq-delivery-count.',
  },
  {
    id: 'rel-idempotency',
    category: 'reliability',
    dimension: 'Idempotency Store',
    v1: 'Not built-in (implemented manually per service)',
    v2: 'Built-in two-phase "0" -> "1" (InMemory, NATS KV, Redis, custom DB store)',
    advantage: 'v2',
    note: 'Prevents duplicate side effects across redeliveries.',
  },
  {
    id: 'rel-regen',
    category: 'reliability',
    dimension: 'Self-Healing Consumer Loop',
    v1: 'Relies solely on jnats internal reconnect',
    v2: 'Automatic consumer/subscription regeneration with backoff (500ms default)',
    advantage: 'v2',
    note: 'Recovers automatically if a server-side consumer is deleted or reset.',
  },
  {
    id: 'rel-isolation',
    category: 'reliability',
    dimension: 'Decode Poison-Pill Isolation',
    v1: 'Per-message DLQ + term()',
    v2: 'Per-message isolation inside batch so valid siblings still execute',
    advantage: 'equal',
    note: 'Both prevent corrupt frames from stalling healthy traffic.',
  },
  {
    id: 'cfg-content-mode',
    category: 'config-deps',
    dimension: 'Content Mode YAML Key',
    v1: 'cvp.eventbus.cloudevents.content-mode',
    v2: 'cvp.eventbus.cloudevents.cvp-content-mode',
    advantage: 'equal',
    note: 'Important rename when migrating application.yaml from v1 to v2.',
  },
  {
    id: 'cfg-runtime-keys',
    category: 'config-deps',
    dimension: 'Consumer & Idempotency YAML',
    v1: 'Connection + storage type + drain timeout; default-broker + console.enabled',
    v2: 'Adds idempotency.*, ack-wait, nak-delay, fetch-timeout, batch-window, heartbeat-interval, consumer-regen-backoff',
    advantage: 'v2',
    note: 'Centralized operational tuning in application.yaml.',
  },
  {
    id: 'cfg-optional-deps',
    category: 'config-deps',
    dimension: 'Optional Maven Dependencies',
    v1: 'com.fasterxml.uuid:java-uuid-generator (optional)',
    v2: 'spring-boot-starter-data-redis (optional, @ConditionalOnClass)',
    advantage: 'equal',
    note: 'Both require cvp-proto, CloudEvents v1.0, jnats, and Spring Boot.',
  },
];

export const SIDE_BY_SIDE_SNIPPETS: SideBySideSnippet[] = [
  {
    id: 'handler',
    title: 'Durable Consumer Implementation',
    summary:
      'v1 uses a specialized typed interface with imperative AckContext; v2 uses a single declarative batch interface with return-value ACKs.',
    v1Label: 'cvp-eventbus (v1) — DurableTypedCvpEventHandler<T>',
    v1Code: `@Component
public class OrderCreatedHandlerV1
        implements DurableTypedCvpEventHandler<OrderCreatedEvent> {

    @Override
    public HandlerType getHandlerType() { return HandlerType.NATS; }

    @Override
    public CvpEventBusSubject getSubject() { return () -> "cvp.orders.created"; }

    @Override
    public Class<OrderCreatedEvent> payloadType() { return OrderCreatedEvent.class; }

    @Override
    public CvpHandlerConfigCustomizer<?> getConfigCustomizer() {
        return NatsHandlerConfigCustomizer.builder()
                .streamName("CVP_ORDERS")
                .durableName("order-worker")
                .build();
    }

    @Override
    public void handle(CloudEvent event, OrderCreatedEvent payload, AckContext ack) {
        if (isLongRunning(payload)) ack.inProgress();
        process(payload);
        ack.ack();
    }
}`,
    v2Label: 'cvp-eventbus-v2 (v2) — Unified Batch CvpEventHandler',
    v2Code: `@Component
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
        return acked;
    }
}`,
  },
  {
    id: 'yaml',
    title: 'Spring Boot application.yaml Configuration',
    summary:
      'v2 drops default-broker and console flags, renames content-mode to cvp-content-mode, and exposes idempotency and pull-loop tuning.',
    v1Label: 'cvp-eventbus (v1)',
    v1Code: `cvp:
  eventbus:
    enabled: true
    default-broker: NATS
    cloudevents:
      source: urn:convpack:order-service
      content-mode: BINARY
    nats:
      servers:
        - nats://localhost:4222
      connection-name: order-service
      default-stream-storage-type: File
      shutdown-drain-timeout: 15s
    console:
      enabled: true`,
    v2Label: 'cvp-eventbus-v2 (v2)',
    v2Code: `cvp:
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
      servers:
        - nats://localhost:4222
      connection-name: order-service-v2
      default-stream-storage-type: File
      ack-wait: 30s
      nak-delay: 2s
      fetch-timeout: 500ms
      batch-window: 50ms
      heartbeat-interval: 10s
      consumer-regen-backoff: 500ms
      shutdown-drain-timeout: 15s`,
  },
];

export const MIGRATION_STEPS: MigrationStep[] = [
  {
    order: 1,
    title: 'Swap dependency & package imports',
    detail:
      'Replace com.convpack:cvp-eventbus with cvp-eventbus-v2 and migrate imports from com.convpack.eventbus.* to com.convpack.eventbus.v2.*.',
  },
  {
    order: 2,
    title: 'Adopt Cvp-prefixed exception classes',
    detail:
      'Update catches/throws to CvpEventBusException, CvpEventSerializationException, CvpNonRetryableEventException, CvpRetryableEventException, and startup CvpInvalidEventHandlerException.',
  },
  {
    order: 3,
    title: 'Update application.yaml keys',
    detail:
      'Rename content-mode to cvp-content-mode, remove default-broker and console.enabled, and configure idempotency.* plus nats.* runtime tuning.',
  },
  {
    order: 4,
    title: 'Construct subjects with CvpEventBusSubjects',
    detail:
      'Replace raw lambdas or custom CvpEventBusSubject implementations with CvpEventBusSubjects.from(...) or buildFrom(...).',
  },
  {
    order: 5,
    title: 'Convert handlers to unified batch CvpEventHandler',
    detail:
      'Replace AckContext calls with return values (null, List.of(), or subset) and decode payloads with EventSerializer#deserializeData.',
  },
  {
    order: 6,
    title: 'Declare streams & switch local tests to NATS (-js)',
    detail:
      'Move stream settings into CvpEventBusDurableStreamInitializer beans and replace ConsoleEventBus smoke tests with Testcontainers NATS JetStream.',
  },
];

export function filterComparisonRows(
  category: ComparisonCategory,
  query: string
): ComparisonRow[] {
  const q = query.trim().toLowerCase();
  return COMPARISON_ROWS.filter((row) => {
    if (category !== 'all' && row.category !== category) {
      return false;
    }
    if (!q) {
      return true;
    }
    return (
      row.dimension.toLowerCase().includes(q) ||
      row.v1.toLowerCase().includes(q) ||
      row.v2.toLowerCase().includes(q) ||
      row.note.toLowerCase().includes(q)
    );
  });
}
