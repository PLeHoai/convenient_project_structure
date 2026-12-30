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
import {
  BROKER_STACK_CATALOG,
  CONFIG_OPTIONS_CATALOG,
  EXCEPTION_BEHAVIOR_MATRIX,
  EXCEPTION_BEST_PRACTICES,
  PRODUCTION_READINESS_CHECKLIST,
  RECIPE_SCOPE_LABELS,
  TROUBLESHOOTING_ROWS,
  buildGuideRecipes,
  filterConfigOptions,
} from './integrationGuideData.ts';
import {
  NAV_GROUPS,
  ORDERED_NAV_ITEMS,
  getAdjacentNavItems,
} from './navigation.ts';
import {
  COMPARISON_CATEGORIES,
  COMPARISON_ROWS,
  MIGRATION_STEPS,
  SIDE_BY_SIDE_SNIPPETS,
  filterComparisonRows,
  recommendVersion,
} from './versionComparisonData.ts';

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
  assert.ok(!v2Doc.summary.includes('###') && !v2Doc.summary.includes('|'), 'Summary must not contain raw markdown heading/table syntax');
  assert.equal(v2Doc.brokerSupportTable?.title, 'Broker Tech Stack Support');
  assert.equal(v2Doc.brokerSupportTable?.rows.length, 3, 'Expected NATS, Kafka, and RabbitMQ broker rows');
  assert.ok(v2Doc.mermaid.includes('flowchart TB'), 'Expected Mermaid flowchart in v2 architecture');
  assert.ok(v2Doc.layers.length >= 5, 'Expected layered component responsibilities');
  assert.ok(v2Doc.dataStrategyTables.length >= 4, 'Expected 4 data strategy tables incl. Cvp*Exception');
  assert.ok(
    v2Doc.dataStrategyTables.some((t) => t.title.includes('Shared Exception Handling')),
    'Expected Shared Exception Handling table in Data & Reliability Strategy'
  );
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

test('integration guide markdown and interactive data helpers stay complete and synced', async () => {
  const guideMd = await fs.readFile(
    path.join(ROOT, 'cvp-eventbus-v2', 'docs', 'INTEGRATION_GUIDE.md'),
    'utf-8'
  );
  for (const token of [
    'cvp-eventbus-v2',
    'cvp.eventbus.cloudevents.cvp-content-mode',
    'CvpEventPublisher',
    'CvpEventHandler',
    'CvpNatsHandlerConfigCustomizer',
    'CvpEventBusDurableStreamInitializer',
    'CvpEventBusIdempotencyCustomStore',
    'cvp-dlq-reason',
    'HandlerContractValidator',
  ]) {
    assert.ok(guideMd.includes(token), `INTEGRATION_GUIDE.md missing expected token: ${token}`);
  }

  assert.equal(filterConfigOptions('all', '').length, CONFIG_OPTIONS_CATALOG.length);
  const yamlOnly = filterConfigOptions('yaml', '');
  assert.ok(yamlOnly.length >= 15 && yamlOnly.every((item) => item.scope === 'yaml'));
  const ackMatches = filterConfigOptions('all', 'ack-wait');
  assert.ok(ackMatches.some((item) => item.name === 'cvp.eventbus.nats.ack-wait'));
  assert.equal(filterConfigOptions('all', 'nonexistent-xyz-token').length, 0);

  const protoDurable = buildGuideRecipes('PROTOBUF', 'DURABLE');
  assert.equal(protoDurable.length, 8);
  const consumingProto = protoDurable.find((r) => r.id === 'consuming');
  assert.ok(consumingProto?.blocks[0].code.includes('OrderCreatedEvent.class'));
  assert.ok(consumingProto?.blocks[0].code.includes('isDurable() { return true; }'));

  const rawCore = buildGuideRecipes('RAW', 'FIRE_AND_FORGET');
  const consumingRaw = rawCore.find((r) => r.id === 'consuming');
  assert.ok(consumingRaw?.blocks[0].code.includes('handleRaw(List<RawEvent> events)'));
  assert.ok(consumingRaw?.blocks[0].code.includes('isDurable() { return false; }'));

  assert.ok(TROUBLESHOOTING_ROWS.length >= 6);
  assert.equal(PRODUCTION_READINESS_CHECKLIST.length, 8);
});

test('cvp-eventbus-v2 exception classes use the Cvp prefix with no stale unprefixed references', async () => {
  const excDir = path.join(
    ROOT,
    'cvp-eventbus-v2',
    'src',
    'main',
    'java',
    'com',
    'convpack',
    'eventbus',
    'v2',
    'api',
    'exception'
  );
  const files = (await fs.readdir(excDir)).sort();
  assert.deepEqual(files, [
    'CvpEventBusException.java',
    'CvpEventSerializationException.java',
    'CvpInvalidEventHandlerException.java',
    'CvpNonRetryableEventException.java',
    'CvpRetryableEventException.java',
  ]);

  const guideMd = await fs.readFile(
    path.join(ROOT, 'cvp-eventbus-v2', 'docs', 'INTEGRATION_GUIDE.md'),
    'utf-8'
  );
  for (const name of [
    'CvpInvalidEventHandlerException',
    'CvpNonRetryableEventException',
    'CvpRetryableEventException',
    'CvpEventSerializationException',
  ]) {
    assert.ok(guideMd.includes(name), `INTEGRATION_GUIDE.md missing ${name}`);
  }

  const unprefixed =
    /(?<![A-Za-z0-9])(EventBusException|EventSerializationException|InvalidEventHandlerException|NonRetryableEventException|RetryableEventException)\b/;
  const mangled =
    /Cvp[A-Za-z]*Cvp(EventBus|EventSerialization|InvalidEventHandler|NonRetryableEvent|RetryableEvent)Exception/;

  const intentionalV1ComparisonFiles = new Set([
    'V1_VS_V2_COMPARISON.md',
    'versionComparisonData.ts',
  ]);

  async function scan(dir: string): Promise<void> {
    for (const entry of await fs.readdir(dir, { withFileTypes: true })) {
      if (['node_modules', 'target', 'dist'].includes(entry.name)) continue;
      if (entry.name === 'explorer.test.ts') continue;
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        await scan(full);
      } else if (['.java', '.md', '.ts', '.tsx', '.yaml', '.yml'].includes(path.extname(entry.name))) {
        const content = await fs.readFile(full, 'utf-8');
        if (!intentionalV1ComparisonFiles.has(entry.name)) {
          assert.ok(!unprefixed.test(content), `Found unprefixed exception name in ${full}`);
        }
        assert.ok(!mangled.test(content), `Found mangled double-Cvp exception name in ${full}`);
      }
    }
  }

  await scan(path.join(ROOT, 'cvp-eventbus-v2'));
  await scan(path.join(ROOT, 'src'));
});

test('sidebar splits into Concepts and Practices with Integration Guide after Spring YAML', () => {
  assert.deepEqual(
    NAV_GROUPS.map((g) => g.label),
    ['Concepts', 'Practices']
  );

  const conceptsIds = NAV_GROUPS[0].items.map((item) => item.id);
  assert.ok(conceptsIds.includes('comparison'), 'v1 vs v2 Comparison must live under Concepts');

  const practicesIds = NAV_GROUPS[1].items.map((item) => item.id);
  const yamlIndex = practicesIds.indexOf('yaml');
  const guideIndex = practicesIds.indexOf('guide');
  assert.ok(yamlIndex >= 0 && guideIndex === yamlIndex + 1, 'Integration Guide must appear immediately after Spring YAML');

  assert.equal(ORDERED_NAV_ITEMS[0].id, 'overview');
  assert.equal(ORDERED_NAV_ITEMS[ORDERED_NAV_ITEMS.length - 1].id, 'guide');

  const comparisonAdj = getAdjacentNavItems('comparison');
  assert.equal(comparisonAdj.previous?.id, 'wire');
  assert.equal(comparisonAdj.next?.id, 'customizer');

  const yamlAdj = getAdjacentNavItems('yaml');
  assert.equal(yamlAdj.next?.id, 'guide');
  const guideAdj = getAdjacentNavItems('guide');
  assert.equal(guideAdj.previous?.id, 'yaml');
  assert.equal(guideAdj.next, null);
});

test('broker stack split, Cvp*Exception matrix, and broker-agnostic docs are complete', async () => {
  assert.deepEqual(
    BROKER_STACK_CATALOG.map((b) => ({ id: b.id, status: b.status })),
    [
      { id: 'NATS', status: 'implemented' },
      { id: 'KAFKA', status: 'planned' },
      { id: 'RABBITMQ', status: 'planned' },
    ]
  );

  const matrixClasses = EXCEPTION_BEHAVIOR_MATRIX.map((r) => r.exceptionClass).sort();
  assert.deepEqual(matrixClasses, [
    'CvpEventBusException',
    'CvpEventSerializationException',
    'CvpInvalidEventHandlerException',
    'CvpNonRetryableEventException',
    'CvpRetryableEventException',
  ]);
  const serRow = EXCEPTION_BEHAVIOR_MATRIX.find((r) => r.exceptionClass === 'CvpEventSerializationException');
  assert.equal(serRow?.extendsClass, 'CvpNonRetryableEventException');
  const retryRow = EXCEPTION_BEHAVIOR_MATRIX.find((r) => r.exceptionClass === 'CvpRetryableEventException');
  assert.ok(retryRow?.durableBehavior.includes('retryDelay'));

  assert.ok(EXCEPTION_BEST_PRACTICES.doItems.length >= 4);
  assert.ok(EXCEPTION_BEST_PRACTICES.avoidItems.length >= 4);
  assert.equal(Object.keys(RECIPE_SCOPE_LABELS).length, 8);

  const guideMd = await fs.readFile(path.join(ROOT, 'cvp-eventbus-v2', 'docs', 'INTEGRATION_GUIDE.md'), 'utf-8');
  assert.ok(guideMd.includes('not only NATS.io'));
  assert.ok(guideMd.includes('CvpBrokerType.KAFKA'));
  assert.ok(guideMd.includes('CvpBrokerType.RABBITMQ'));
  assert.ok(guideMd.includes('retryDelay()'));
  assert.ok(guideMd.includes('CvpEventSerializationException` extends `CvpNonRetryableEventException'));

  const readmeMd = await fs.readFile(path.join(ROOT, 'cvp-eventbus-v2', 'README.md'), 'utf-8');
  assert.ok(readmeMd.includes('Broker-Agnostic Shared Core'));
  assert.ok(readmeMd.includes('Apache Kafka (`KAFKA`)'));
  assert.ok(readmeMd.includes('RabbitMQ (`RABBITMQ`)'));

  const archMd = await fs.readFile(
    path.join(ROOT, 'cvp-eventbus-v2', 'docs', 'ARCHITECTURE_AND_DECISIONS.md'),
    'utf-8'
  );
  assert.ok(archMd.includes('broker-agnostic'));
  assert.ok(archMd.includes('Shared Exception Handling & Failure Classification'));
});

test('v1 vs v2 comparison report, decision helper, and cross-links stay complete', async () => {
  const defaultRec = recommendVersion([]);
  assert.equal(defaultRec.recommended, 'v2');

  const v2Rec = recommendVersion(['batch', 'idempotency', 'ops-resilience']);
  assert.equal(v2Rec.recommended, 'v2');
  assert.ok(v2Rec.v2Score > v2Rec.v1Score);

  const v1Rec = recommendVersion(['typed-single', 'ack-context', 'console-bus']);
  assert.equal(v1Rec.recommended, 'v1');
  assert.ok(v1Rec.v1Score > v1Rec.v2Score);

  const tieRec = recommendVersion(['batch', 'console-bus']);
  assert.equal(tieRec.recommended, 'either');
  assert.equal(tieRec.v1Score, tieRec.v2Score);

  assert.equal(COMPARISON_CATEGORIES.length, 7);
  assert.equal(filterComparisonRows('all', '').length, COMPARISON_ROWS.length);
  assert.ok(filterComparisonRows('reliability', 'dlq').some((r) => r.id === 'rel-dlq'));
  assert.equal(SIDE_BY_SIDE_SNIPPETS.length, 2);
  assert.equal(MIGRATION_STEPS.length, 6);

  const comparisonMd = await fs.readFile(
    path.join(ROOT, 'cvp-eventbus-v2', 'docs', 'V1_VS_V2_COMPARISON.md'),
    'utf-8'
  );
  for (const token of [
    'ConsoleEventBus',
    'DurableTypedCvpEventHandler',
    'CvpEventBusDurableStreamInitializer',
    'CvpInvalidEventHandlerException',
    'cvp.eventbus.cloudevents.cvp-content-mode',
    'Migration Checklist',
  ]) {
    assert.ok(comparisonMd.includes(token), `V1_VS_V2_COMPARISON.md missing token: ${token}`);
  }

  const readmeMd = await fs.readFile(path.join(ROOT, 'cvp-eventbus-v2', 'README.md'), 'utf-8');
  assert.ok(readmeMd.includes('./docs/V1_VS_V2_COMPARISON.md'));

  const guideMd = await fs.readFile(path.join(ROOT, 'cvp-eventbus-v2', 'docs', 'INTEGRATION_GUIDE.md'), 'utf-8');
  assert.ok(guideMd.includes('./V1_VS_V2_COMPARISON.md'));
});

test('app-construct Java sources use com.convpack.app_construct.*, config/READMEs and Explorer stay synced', async () => {
  const javaRoot = path.join(ROOT, 'app-construct', 'src', 'main', 'java');
  const javaFiles: string[] = [];

  async function collectJava(dir: string): Promise<void> {
    for (const entry of await fs.readdir(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        await collectJava(full);
      } else if (entry.name.endsWith('.java')) {
        javaFiles.push(full);
      }
    }
  }

  await collectJava(javaRoot);
  assert.equal(javaFiles.length, 18, 'Expected 18 Java files in app-construct');

  for (const file of javaFiles) {
    const relDir = path.relative(javaRoot, path.dirname(file)).split(path.sep).join('.');
    assert.ok(
      relDir === 'com.convpack.app_construct' || relDir.startsWith('com.convpack.app_construct.'),
      `Expected ${file} under com.convpack.app_construct.*`
    );
    const content = await fs.readFile(file, 'utf-8');
    assert.ok(
      content.includes(`package ${relDir};`),
      `Expected package declaration "package ${relDir};" in ${file}`
    );
    assert.ok(
      !content.includes('com.convpack.news'),
      `Found stale com.convpack.news reference in ${file}`
    );
  }

  const mainJava = await fs.readFile(
    path.join(javaRoot, 'com', 'convpack', 'app_construct', 'Main.java'),
    'utf-8'
  );
  assert.ok(mainJava.includes('@ComponentScan(basePackages = {"com.convpack"})'));

  const appYaml = await fs.readFile(
    path.join(ROOT, 'app-construct', 'src', 'main', 'resources', 'application.yaml'),
    'utf-8'
  );
  assert.ok(appYaml.includes('name: app-construct'));

  const moduleReadme = await fs.readFile(path.join(ROOT, 'app-construct', 'README.md'), 'utf-8');
  assert.ok(moduleReadme.includes('com.convpack.app_construct.*'));

  const rootReadme = await fs.readFile(path.join(ROOT, 'README.md'), 'utf-8');
  assert.ok(rootReadme.includes('./app-construct/README.md'));
  assert.ok(!rootReadme.includes('com.convpack.news'));

  const serverTs = await fs.readFile(path.join(ROOT, 'server.ts'), 'utf-8');
  assert.ok(serverTs.includes("'app-construct'"));
  assert.ok(!serverTs.includes("'application'"));
});
