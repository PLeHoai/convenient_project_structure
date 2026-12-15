import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
import {
  parseArchitectureMarkdown,
  parseProtoFile,
  parseSequenceMarkdown,
} from './docParsers.ts';
import {
  DEFAULT_HANDLER_STATE,
  DEFAULT_STREAM_STATE,
  NATS_RAW_EVENT_ID_HEADER,
  generateV2HandlerCode,
  generateV2SpringYaml,
  generateV2StreamInitializerCode,
  validateHandlerConfig,
  validateStreamInitializerConfig,
} from './v2Codegen.ts';

const ROOT = process.cwd();

test('parseProtoFile parses root ./proto/order_events.proto messages', async () => {
  const raw = await fs.readFile(path.join(ROOT, 'proto', 'order_events.proto'), 'utf-8');
  const messages = parseProtoFile(raw, 'proto/order_events.proto');
  assert.ok(messages.length >= 2, 'Expected at least 2 proto messages');
  assert.ok(
    messages.some((m) => m.name === 'OrderCreatedEvent' && m.fields.length >= 4),
    'Expected OrderCreatedEvent with parsed fields'
  );
});

test('parseSequenceMarkdown parses all 5 cvp-eventbus-v2 sequence flows', async () => {
  const dir = path.join(ROOT, 'cvp-eventbus-v2', 'docs', 'sequence-flows');
  const entries = (await fs.readdir(dir)).filter((f) => /^\d{2}-.*\.md$/.test(f)).sort();
  assert.equal(entries.length, 5, 'Expected 5 numbered v2 sequence flow docs');

  for (const file of entries) {
    const raw = await fs.readFile(path.join(dir, file), 'utf-8');
    const parsed = parseSequenceMarkdown(raw, file, `cvp-eventbus-v2/docs/sequence-flows/${file}`);
    assert.ok(parsed, `Failed to parse ${file}`);
    assert.ok(parsed.mermaid.includes('sequenceDiagram'), `Expected sequenceDiagram in ${file}`);
    assert.ok(parsed.layers.length >= 2, `Expected Participating Layers table in ${file}`);
  }
});

test('parseArchitectureMarkdown parses v2 and v1 Architecture & ADRs docs', async () => {
  const v2Raw = await fs.readFile(
    path.join(ROOT, 'cvp-eventbus-v2', 'docs', 'ARCHITECTURE_AND_DECISIONS.md'),
    'utf-8'
  );
  const v2Doc = parseArchitectureMarkdown(
    v2Raw,
    'v2',
    'cvp-eventbus-v2/docs/ARCHITECTURE_AND_DECISIONS.md'
  );
  assert.ok(v2Doc, 'Expected v2 architecture doc to parse');
  assert.ok(v2Doc.mermaid.includes('flowchart TB'), 'Expected Mermaid flowchart in v2 architecture');
  assert.ok(v2Doc.layers.length >= 5, 'Expected layered component responsibilities');
  assert.ok(v2Doc.dataStrategyTables.length >= 3, 'Expected data strategy tables');
  assert.equal(v2Doc.decisions.length, 8, 'Expected 8 v2 ADRs');
  for (const adr of v2Doc.decisions) {
    assert.ok(adr.chosenApproach.length > 10, `${adr.id} missing chosenApproach`);
    assert.ok(adr.why.length > 10, `${adr.id} missing why`);
    assert.ok(adr.alternativesConsidered.length > 10, `${adr.id} missing alternativesConsidered`);
  }

  const v1Raw = await fs.readFile(
    path.join(ROOT, 'cvp-eventbus', 'docs', 'ARCHITECTURE_AND_DECISIONS.md'),
    'utf-8'
  );
  const v1Doc = parseArchitectureMarkdown(
    v1Raw,
    'v1',
    'cvp-eventbus/docs/ARCHITECTURE_AND_DECISIONS.md'
  );
  assert.ok(v1Doc, 'Expected v1 architecture doc to parse');
  assert.ok(v1Doc.decisions.length >= 3, 'Expected v1 ADRs');
});

test('v2Codegen generates valid Handler + Customizer, Stream Initializer, and Spring YAML', () => {
  const handlerNotices = validateHandlerConfig(DEFAULT_HANDLER_STATE);
  assert.ok(handlerNotices.every((n) => n.level !== 'error'));

  const handlerCode = generateV2HandlerCode(DEFAULT_HANDLER_STATE);
  assert.ok(handlerCode.includes('implements CvpEventHandler'));
  assert.ok(handlerCode.includes('CvpNatsHandlerConfigCustomizer.builder()'));
  assert.ok(handlerCode.includes('CvpEventBusSubjects.buildFrom('));
  assert.ok(handlerCode.includes('handle(List<CloudEvent> events)'));

  const rawHandlerCode = generateV2HandlerCode({
    ...DEFAULT_HANDLER_STATE,
    useCloudEvent: false,
  });
  assert.ok(rawHandlerCode.includes('handleRaw(List<RawEvent> events)'));

  const badHandlerNotices = validateHandlerConfig({
    ...DEFAULT_HANDLER_STATE,
    maxDeliver: 0,
    numReplicas: 2,
  });
  assert.ok(badHandlerNotices.some((n) => n.level === 'error'));
  assert.ok(badHandlerNotices.some((n) => n.level === 'warning'));

  const streamNotices = validateStreamInitializerConfig(DEFAULT_STREAM_STATE);
  assert.ok(streamNotices.every((n) => n.level !== 'error'));

  const streamCode = generateV2StreamInitializerCode(DEFAULT_STREAM_STATE);
  assert.ok(streamCode.includes('implements CvpEventBusDurableStreamInitializer'));
  assert.ok(streamCode.includes('CvpNatsStreamConfigCustomizer.builder()'));
  assert.ok(streamCode.includes('CompressionOption.S2'));

  const badStreamNotices = validateStreamInitializerConfig({
    ...DEFAULT_STREAM_STATE,
    streamName: 'bad stream!',
    replicas: 6,
  });
  assert.ok(badStreamNotices.filter((n) => n.level === 'error').length >= 2);

  const yaml = generateV2SpringYaml({
    sourceUri: 'urn:convpack:order-service',
    cvpContentMode: 'STRUCTURED',
    idempotencyType: 'NATS_KV',
    idempotencyTtl: '24h',
    natsKvBucket: 'cvp_eventbus_idempotency',
    redisKeyPrefix: 'cvp:eventbus:idem:',
    natsUrl: 'nats://localhost:4222',
    connectionName: 'order-service-eventbus-v2',
    storageType: 'File',
    ackWaitSeconds: 30,
    nakDelaySeconds: 2,
    heartbeatSeconds: 10,
    drainSeconds: 15,
  });
  assert.ok(yaml.includes('cvp-content-mode: STRUCTURED'));
  assert.ok(!yaml.includes('\n      content-mode:'));
});

test('synced Java contracts, example YAML, and v2/v1 docs stay aligned', async () => {
  const exampleYaml = await fs.readFile(
    path.join(ROOT, 'cvp-eventbus-v2', 'src', 'main', 'resources', 'application-eventbus-v2-example.yaml'),
    'utf-8'
  );
  assert.ok(
    exampleYaml.includes('cvp-content-mode: BINARY'),
    'v2 example YAML must bind cvp-content-mode matching EventBusV2Properties#cvpContentMode'
  );

  const codecJava = await fs.readFile(
    path.join(ROOT, 'cvp-eventbus-v2', 'src', 'main', 'java', 'com', 'convpack', 'eventbus', 'v2', 'broker', 'nats', 'NatsCloudEventCodec.java'),
    'utf-8'
  );
  assert.ok(
    codecJava.includes(`HEADER_RAW_EVENT_ID = "${NATS_RAW_EVENT_ID_HEADER}"`),
    'Explorer raw header constant must match NatsCloudEventCodec.HEADER_RAW_EVENT_ID'
  );

  const v2Seq2 = await fs.readFile(
    path.join(ROOT, 'cvp-eventbus-v2', 'docs', 'sequence-flows', '02-outbound-publish-cloudevents-raw-and-partitions.md'),
    'utf-8'
  );
  assert.ok(v2Seq2.includes('CvpCloudEventFactory'));
  assert.ok(v2Seq2.includes('CvpContentMode'));
  assert.ok(v2Seq2.includes('x-cvp-event-id'));

  const v1Seq2 = await fs.readFile(
    path.join(ROOT, 'cvp-eventbus', 'docs', 'sequence-flows', '02-outbound-publish.md'),
    'utf-8'
  );
  assert.ok(v1Seq2.includes('defaultContentMode'));
  assert.ok(!v1Seq2.includes('CvpCloudEventFactory'));
});
