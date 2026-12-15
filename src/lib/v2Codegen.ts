export interface ValidationNotice {
  level: 'error' | 'warning' | 'ok';
  message: string;
}

export interface V2HandlerWorkbenchState {
  className: string;
  prefixEnumName: string;
  prefixValue: string;
  subjectSuffix: string;
  durable: boolean;
  useCloudEvent: boolean;
  numberOfInstances: number;
  numberOfPartitions: number;
  batchSize: number;
  consumeDelayMs: number;
  maxDeliver: number;
  useIdempotencyStore: boolean;
  streamName: string;
  durableName: string;
  deliverPolicy: 'All' | 'Last' | 'New' | 'ByStartSequence' | 'ByStartTime' | 'LastPerSubject';
  ackWaitSec: number;
  maxAckPending: number;
  nakDelaySec: number;
  heartbeatIntervalSec: number;
  inactiveThresholdMin: number;
  numReplicas: number;
  enableBackOff: boolean;
  queueGroup: string;
}

export interface V2StreamInitializerState {
  className: string;
  streamName: string;
  subjectPatterns: string;
  autoUpdate: boolean;
  description: string;
  storageType: 'File' | 'Memory';
  retentionPolicy: 'Limits' | 'Interest' | 'WorkQueue';
  discardPolicy: 'Old' | 'New';
  discardNewPerSubject: boolean;
  maxAgeDays: number;
  maxBytesMb: number;
  duplicateWindowSec: number;
  replicas: number;
  compressionOption: 'None' | 'S2';
  allowDirect: boolean;
  denyDelete: boolean;
  denyPurge: boolean;
}

export const DEFAULT_HANDLER_STATE: V2HandlerWorkbenchState = {
  className: 'OrderCreatedEventHandler',
  prefixEnumName: 'OrderSubjects',
  prefixValue: 'cvp.orders',
  subjectSuffix: 'created',
  durable: true,
  useCloudEvent: true,
  numberOfInstances: 4,
  numberOfPartitions: 3,
  batchSize: 20,
  consumeDelayMs: 50,
  maxDeliver: 3,
  useIdempotencyStore: true,
  streamName: 'CVP_ORDERS',
  durableName: 'order-billing-worker',
  deliverPolicy: 'All',
  ackWaitSec: 45,
  maxAckPending: 2000,
  nakDelaySec: 3,
  heartbeatIntervalSec: 12,
  inactiveThresholdMin: 120,
  numReplicas: 3,
  enableBackOff: true,
  queueGroup: 'orders-core-group',
};

export const DEFAULT_STREAM_STATE: V2StreamInitializerState = {
  className: 'OrdersDurableStreamInitializer',
  streamName: 'CVP_ORDERS',
  subjectPatterns: 'cvp.orders.>',
  autoUpdate: true,
  description: 'Durable order lifecycle events stream',
  storageType: 'File',
  retentionPolicy: 'Limits',
  discardPolicy: 'Old',
  discardNewPerSubject: false,
  maxAgeDays: 7,
  maxBytesMb: 5120,
  duplicateWindowSec: 120,
  replicas: 3,
  compressionOption: 'S2',
  allowDirect: true,
  denyDelete: false,
  denyPurge: false,
};

export function validateHandlerConfig(state: V2HandlerWorkbenchState): ValidationNotice[] {
  const notices: ValidationNotice[] = [];

  if (!state.prefixValue.trim() || !state.subjectSuffix.trim()) {
    notices.push({
      level: 'error',
      message: 'Subject prefix and suffix are required to construct a valid CvpEventBusSubject.',
    });
  }
  if (state.numberOfInstances < 1 || state.batchSize < 1 || state.numberOfPartitions < 1) {
    notices.push({
      level: 'error',
      message: 'numberOfInstances, batchSize, and numberOfPartitions must all be >= 1.',
    });
  }
  if (state.maxDeliver < 1) {
    notices.push({
      level: 'error',
      message: 'maxDeliver must be >= 1 (default 3 before routing to <subject>.dlq).',
    });
  }
  if (state.durable && state.heartbeatIntervalSec >= state.ackWaitSec) {
    notices.push({
      level: 'warning',
      message:
        'heartbeatInterval >= ackWait; CvpNatsHandlerConfigCustomizer will automatically clamp heartbeat to ackWait / 2.',
    });
  }
  if (state.durable && state.numReplicas > 1 && state.numReplicas % 2 === 0) {
    notices.push({
      level: 'warning',
      message: `numReplicas=${state.numReplicas} is even; JetStream Raft clusters recommend 1, 3, or 5 replicas.`,
    });
  }
  if (state.numberOfPartitions > 1) {
    notices.push({
      level: 'ok',
      message: `Auto-binds ${state.numberOfPartitions} consumers to ${state.prefixValue}.${state.subjectSuffix}.partition.0 .. .partition.${state.numberOfPartitions - 1}.`,
    });
  }
  if (notices.every((n) => n.level !== 'error')) {
    notices.push({
      level: 'ok',
      message: state.useCloudEvent
        ? 'Contract valid: useCloudEvent()=true requires handle(List<CloudEvent>); AckPolicy.Explicit enforced.'
        : 'Contract valid: useCloudEvent()=false requires handleRaw(List<RawEvent>); AckPolicy.Explicit enforced.',
    });
  }

  return notices;
}

export function validateStreamInitializerConfig(state: V2StreamInitializerState): ValidationNotice[] {
  const notices: ValidationNotice[] = [];

  if (!state.streamName.trim() || !/^[A-Za-z0-9_-]+$/.test(state.streamName.trim())) {
    notices.push({
      level: 'error',
      message: 'streamName must be non-blank and use NATS-safe characters [A-Za-z0-9_-].',
    });
  }
  const patterns = state.subjectPatterns
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);
  if (patterns.length === 0) {
    notices.push({
      level: 'error',
      message: 'At least one CvpEventBusSubject pattern is required (e.g. cvp.orders.>).',
    });
  }
  if (state.replicas < 1 || state.replicas > 5) {
    notices.push({
      level: 'error',
      message: 'JetStream stream replicas must be between 1 and 5.',
    });
  } else if (state.replicas > 1 && state.replicas % 2 === 0) {
    notices.push({
      level: 'warning',
      message: `replicas=${state.replicas} is even; Raft consensus performs best with 1, 3, or 5 replicas.`,
    });
  }
  if (state.discardNewPerSubject && state.discardPolicy !== 'New') {
    notices.push({
      level: 'warning',
      message: 'discardNewPerSubject is only effective when discardPolicy is DiscardPolicy.New.',
    });
  }
  if (notices.every((n) => n.level !== 'error')) {
    notices.push({
      level: 'ok',
      message:
        'Phase 1 startup executes CvpNatsStreamInitializerManager first; immutable StorageType is safely preserved on autoUpdate.',
    });
  }

  return notices;
}

export function generateV2HandlerCode(state: V2HandlerWorkbenchState): string {
  const composedSubject = `${state.prefixValue.trim()}.${state.subjectSuffix.trim()}`;
  const customizerLines: string[] = [];

  if (state.durable) {
    if (state.streamName.trim()) {
      customizerLines.push(`                .streamName("${state.streamName.trim()}")`);
    }
    if (state.durableName.trim()) {
      customizerLines.push(`                .durableName("${state.durableName.trim()}")`);
    }
    customizerLines.push(`                .deliverPolicy(DeliverPolicy.${state.deliverPolicy})`);
    customizerLines.push(`                .ackWait(Duration.ofSeconds(${state.ackWaitSec}))`);
    customizerLines.push(`                .maxDeliver(${state.maxDeliver})`);
    customizerLines.push(`                .maxAckPending(${state.maxAckPending}L)`);
    if (state.enableBackOff) {
      customizerLines.push(
        `                .backOff(List.of(Duration.ofSeconds(2), Duration.ofSeconds(10), Duration.ofSeconds(30)))`
      );
    }
    customizerLines.push(
      `                .inactiveThreshold(Duration.ofMinutes(${state.inactiveThresholdMin}))`
    );
    customizerLines.push(`                .numReplicas(${state.numReplicas})`);
    customizerLines.push(`                .nakDelay(Duration.ofSeconds(${state.nakDelaySec}))`);
    customizerLines.push(
      `                .heartbeatInterval(Duration.ofSeconds(${state.heartbeatIntervalSec}))`
    );
  } else {
    if (state.queueGroup.trim()) {
      customizerLines.push(`                .queueGroup("${state.queueGroup.trim()}")`);
    }
    customizerLines.push(`                .fetchTimeout(Duration.ofMillis(500))`);
    customizerLines.push(`                .batchWindow(Duration.ofMillis(50))`);
  }

  const methodBlock = state.useCloudEvent
    ? `    @Override
    public List<CloudEvent> handle(List<CloudEvent> events) {
        List<CloudEvent> succeeded = new ArrayList<>(events.size());
        for (CloudEvent event : events) {
            // Decode JSON or root ./proto Protobuf payload & run business logic
            succeeded.add(event);
        }
        // Return null -> ACK all | List.of() -> NAK all | subset -> partial ACK/NAK
        return succeeded;
    }`
    : `    @Override
    public boolean useCloudEvent() {
        return false;
    }

    @Override
    public List<RawEvent> handleRaw(List<RawEvent> events) {
        for (RawEvent raw : events) {
            // Inspect raw.eventId() and raw.data() (byte[])
        }
        // Return null -> ACK entire batch
        return null;
    }`;

  return `package com.convpack.orders.messaging;

import com.convpack.eventbus.v2.api.CvpBrokerType;
import com.convpack.eventbus.v2.api.CvpEventBusHandlerConfigCustomizer;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventBusSubjects;
import com.convpack.eventbus.v2.api.CvpEventHandler;
${state.useCloudEvent ? 'import io.cloudevents.CloudEvent;' : 'import com.convpack.eventbus.v2.api.RawEvent;'}
import com.convpack.eventbus.v2.broker.nats.CvpNatsHandlerConfigCustomizer;
${state.durable ? 'import io.nats.client.api.DeliverPolicy;\n' : ''}import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

@Component
public class ${state.className.trim() || 'CustomEventHandler'} implements CvpEventHandler {

    // Composed from domain prefix -> "${composedSubject}"
    private static final CvpEventBusSubject SUBJECT = CvpEventBusSubjects.buildFrom(
            () -> "${state.prefixValue.trim()}",
            CvpEventBusSubjects.from("${state.subjectSuffix.trim()}")
    );

    @Override
    public CvpBrokerType handlerType() {
        return CvpBrokerType.NATS;
    }

    @Override
    public CvpEventBusSubject subject() {
        return SUBJECT;
    }

    @Override
    public boolean isDurable() {
        return ${state.durable};
    }

    @Override
    public int numberOfInstances() {
        return ${state.numberOfInstances};
    }

    @Override
    public int numberOfPartitions() {
        // ${state.numberOfPartitions > 1 ? `Auto-subscribes to ${composedSubject}.partition.0 .. .partition.${state.numberOfPartitions - 1}` : 'Single unpartitioned subject'}
        return ${state.numberOfPartitions};
    }

    @Override
    public int batchSize() {
        return ${state.batchSize};
    }

    @Override
    public Duration consumeDelay() {
        return Duration.ofMillis(${state.consumeDelayMs});
    }

    @Override
    public int maxDeliver() {
        return ${state.maxDeliver};
    }

    @Override
    public boolean useIdempotencyStore() {
        return ${state.useIdempotencyStore}; // Two-phase "0" (in-progress) -> "1" (processed)
    }

    @Override
    public CvpEventBusHandlerConfigCustomizer configCustomizer() {
        return CvpNatsHandlerConfigCustomizer.builder()
${customizerLines.join('\n')}
                .build();
    }

${methodBlock}
}`;
}

export function generateV2StreamInitializerCode(state: V2StreamInitializerState): string {
  const patterns = state.subjectPatterns
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);
  const subjectEntries =
    patterns.length > 0
      ? patterns.map((p) => `                CvpEventBusSubjects.from("${p}")`).join(',\n')
      : `                CvpEventBusSubjects.from("cvp.orders.>")`;

  return `package com.convpack.orders.messaging;

import com.convpack.eventbus.v2.api.CvpBrokerType;
import com.convpack.eventbus.v2.api.CvpEventBusDurableStreamInitializer;
import com.convpack.eventbus.v2.api.CvpEventBusStreamConfigCustomizer;
import com.convpack.eventbus.v2.api.CvpEventBusSubject;
import com.convpack.eventbus.v2.api.CvpEventBusSubjects;
import com.convpack.eventbus.v2.broker.nats.CvpNatsStreamConfigCustomizer;
import io.nats.client.api.CompressionOption;
import io.nats.client.api.DiscardPolicy;
import io.nats.client.api.RetentionPolicy;
import io.nats.client.api.StorageType;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

@Component
public class ${state.className.trim() || 'OrdersDurableStreamInitializer'}
        implements CvpEventBusDurableStreamInitializer {

    @Override
    public CvpBrokerType brokerType() {
        return CvpBrokerType.NATS;
    }

    @Override
    public String streamName() {
        return "${state.streamName.trim() || 'CVP_ORDERS'}";
    }

    @Override
    public List<CvpEventBusSubject> subjects() {
        return List.of(
${subjectEntries}
        );
    }

    @Override
    public boolean autoUpdate() {
        return ${state.autoUpdate};
    }

    @Override
    public CvpEventBusStreamConfigCustomizer streamConfigCustomizer() {
        return CvpNatsStreamConfigCustomizer.builder()
                .description("${state.description.trim()}")
                .storageType(StorageType.${state.storageType})
                .retentionPolicy(RetentionPolicy.${state.retentionPolicy})
                .discardPolicy(DiscardPolicy.${state.discardPolicy})
                .discardNewPerSubject(${state.discardNewPerSubject})
                .maxAge(Duration.ofDays(${state.maxAgeDays}))
                .maxBytes(${state.maxBytesMb}L * 1024L * 1024L)
                .duplicateWindow(Duration.ofSeconds(${state.duplicateWindowSec}))
                .replicas(${state.replicas})
                .compressionOption(CompressionOption.${state.compressionOption})
                .allowDirect(${state.allowDirect})
                .denyDelete(${state.denyDelete})
                .denyPurge(${state.denyPurge})
                .build();
    }
}`;
}

export const NATS_RAW_EVENT_ID_HEADER = 'x-cvp-event-id';

export interface V2SpringYamlState {
  sourceUri: string;
  cvpContentMode: 'BINARY' | 'STRUCTURED';
  idempotencyType: 'IN_MEMORY' | 'NATS_KV' | 'REDIS';
  idempotencyTtl: string;
  natsKvBucket: string;
  redisKeyPrefix: string;
  natsUrl: string;
  connectionName: string;
  storageType: 'File' | 'Memory';
  ackWaitSeconds: number;
  nakDelaySeconds: number;
  heartbeatSeconds: number;
  drainSeconds: number;
}

export function generateV2SpringYaml(state: V2SpringYamlState): string {
  return `cvp:
  eventbus:
    enabled: true
    cloudevents:
      source: ${state.sourceUri}
      cvp-content-mode: ${state.cvpContentMode}
    idempotency:
      # IN_MEMORY (default) | NATS_KV | REDIS
      # Overridden by CvpEventBusIdempotencyCustomStore bean if present
      type: ${state.idempotencyType}
      default-ttl: ${state.idempotencyTtl}
      nats-kv-bucket: ${state.natsKvBucket}
      redis-key-prefix: ${state.redisKeyPrefix}
    nats:
      enabled: true
      servers:
        - ${state.natsUrl}
      connection-name: ${state.connectionName}
      connection-timeout: 10s
      reconnect-wait: 2s
      max-reconnects: -1
      default-stream-storage-type: ${state.storageType}
      ack-wait: ${state.ackWaitSeconds}s
      nak-delay: ${state.nakDelaySeconds}s
      fetch-timeout: 500ms
      batch-window: 50ms
      heartbeat-interval: ${state.heartbeatSeconds}s
      consumer-regen-backoff: 500ms
      shutdown-drain-timeout: ${state.drainSeconds}s`;
}
