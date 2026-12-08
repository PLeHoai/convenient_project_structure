import { useMemo, useState } from 'react';
import { Check, Copy } from 'lucide-react';
import type { BrokerType } from '../types';

const NATS_TOKEN_RE = /^[A-Za-z0-9_\-*>$]+$/;
const KAFKA_TOPIC_RE = /^[A-Za-z0-9._-]+$/;

interface ValidationResult {
  valid: boolean;
  resolvedDestination: string;
  resolvedDlq: string | null;
  errors: string[];
}

function validateAndResolve(
  broker: BrokerType,
  subject: string,
  dlqSubject: string,
  durable: boolean,
  streamName: string,
  durableName: string,
  groupId: string,
  concurrency: number
): ValidationResult {
  const errors: string[] = [];
  const trimmed = subject.trim();
  if (!trimmed) {
    errors.push('CvpEventBusSubject canonicalName must not be blank.');
  }

  const segments = trimmed ? trimmed.split('.').map((s) => s.trim()) : [];
  let resolvedDestination = segments.join('.');

  if (broker === 'NATS') {
    segments.forEach((seg, idx) => {
      if (!seg) {
        errors.push('NATS subject contains an empty token.');
      } else if (!NATS_TOKEN_RE.test(seg)) {
        errors.push(`Invalid NATS subject token "${seg}".`);
      } else if (seg === '>' && idx !== segments.length - 1) {
        errors.push('NATS ">" wildcard must be the final token.');
      }
    });
    if (durable && !streamName.trim()) {
      errors.push('streamName is required when durable=true for NATS JetStream.');
    }
    if (durable && !durableName.trim()) {
      errors.push('durableName is required when durable=true for NATS JetStream.');
    }
  } else if (broker === 'KAFKA') {
    if (resolvedDestination.length > 249) {
      errors.push('Kafka topic exceeds 249 characters.');
    }
    if (resolvedDestination === '.' || resolvedDestination === '..') {
      errors.push('Kafka topic cannot be "." or "..".');
    }
    if (resolvedDestination && !KAFKA_TOPIC_RE.test(resolvedDestination)) {
      errors.push('Kafka topic contains unsupported characters (NATS wildcards * or > are not valid Kafka topics).');
    }
    if (durable && !groupId.trim()) {
      errors.push('groupId is required when durable=true for Kafka consumers.');
    }
  }

  let resolvedDlq: string | null = null;
  const trimmedDlq = dlqSubject.trim();
  if (trimmedDlq) {
    const dlqSegments = trimmedDlq.split('.').map((s) => s.trim());
    resolvedDlq = dlqSegments.join('.');
    if (broker === 'NATS') {
      for (const tok of dlqSegments) {
        if (tok === '*' || tok === '>') {
          errors.push(`DLQ publish destination cannot contain NATS wildcard "${tok}".`);
        }
      }
    } else if (broker === 'KAFKA' && !KAFKA_TOPIC_RE.test(resolvedDlq)) {
      errors.push('DLQ Kafka topic contains unsupported characters.');
    }
  }

  if (concurrency < 1) {
    errors.push('concurrency must be >= 1.');
  }

  return {
    valid: errors.length === 0,
    resolvedDestination,
    resolvedDlq,
    errors,
  };
}

export function CustomizerWorkbench() {
  const [broker, setBroker] = useState<BrokerType>('NATS');
  const [subject, setSubject] = useState<string>('cvp.orders.created');
  const [dlqSubject, setDlqSubject] = useState<string>('cvp.orders.dlq');
  const [durable, setDurable] = useState<boolean>(true);
  const [streamName, setStreamName] = useState<string>('CVP_ORDERS');
  const [durableName, setDurableName] = useState<string>('order-created-worker');
  const [queueGroup, setQueueGroup] = useState<string>('order-workers');
  const [groupId, setGroupId] = useState<string>('orders-consumer-group');
  const [concurrency, setConcurrency] = useState<number>(4);
  const [maxDeliver, setMaxDeliver] = useState<number>(5);
  const [ackWaitSeconds, setAckWaitSeconds] = useState<number>(30);
  const [copied, setCopied] = useState<boolean>(false);

  const validation = useMemo(
    () =>
      validateAndResolve(
        broker,
        subject,
        dlqSubject,
        durable,
        streamName,
        durableName,
        groupId,
        concurrency
      ),
    [broker, subject, dlqSubject, durable, streamName, durableName, groupId, concurrency]
  );

  const generatedJava = useMemo(() => {
    const handlerIface = durable
      ? 'DurableTypedCvpEventHandler<OrderCreatedEvent>'
      : 'TypedCvpEventHandler<OrderCreatedEvent>';
    const handleSig = durable
      ? 'public void handle(CloudEvent event, OrderCreatedEvent payload, AckContext ack)'
      : 'public void handle(CloudEvent event, OrderCreatedEvent payload)';
    const handleBody = durable
      ? '        // Process cvp-proto OrderCreatedEvent; auto-acks on return or call ack.ack()\n        ack.ack();'
      : '        // Fire-and-forget processing of cvp-proto OrderCreatedEvent';

    let customizerBlock: string;
    if (broker === 'NATS') {
      const lines = [
        '        return NatsHandlerConfigCustomizer.builder()',
        '                .subject(getSubject())',
        dlqSubject.trim() ? `                .dlqSubject(CvpEventBusSubject.of("${dlqSubject.trim()}"))` : null,
        `                .durable(${durable})`,
        durable ? `                .streamName("${streamName.trim()}")` : null,
        durable ? `                .durableName("${durableName.trim()}")` : null,
        durable ? `                .maxDeliver(${maxDeliver})` : null,
        durable ? `                .ackWait(Duration.ofSeconds(${ackWaitSeconds}))` : null,
        !durable && queueGroup.trim() ? `                .queueGroup("${queueGroup.trim()}")` : null,
        `                .concurrency(${concurrency})`,
        '                .build();',
      ].filter(Boolean);
      customizerBlock = lines.join('\n');
    } else if (broker === 'KAFKA') {
      const lines = [
        '        return KafkaHandlerConfigCustomizer.builder()',
        '                .subject(getSubject())',
        dlqSubject.trim() ? `                .dlqSubject(CvpEventBusSubject.of("${dlqSubject.trim()}"))` : null,
        `                .durable(${durable})`,
        durable ? `                .groupId("${groupId.trim()}")` : null,
        `                .concurrency(${concurrency})`,
        '                .build();',
      ].filter(Boolean);
      customizerBlock = lines.join('\n');
    } else {
      const lines = [
        '        return ConsoleHandlerConfigCustomizer.builder()',
        '                .subject(getSubject())',
        dlqSubject.trim() ? `                .dlqSubject(CvpEventBusSubject.of("${dlqSubject.trim()}"))` : null,
        `                .durable(${durable})`,
        `                .concurrency(${concurrency})`,
        '                .build();',
      ].filter(Boolean);
      customizerBlock = lines.join('\n');
    }

    const customizerType =
      broker === 'NATS'
        ? 'NatsHandlerConfig'
        : broker === 'KAFKA'
          ? 'KafkaHandlerConfig'
          : 'ConsoleHandlerConfig';

    return `@Component
public class OrderCreatedHandler implements ${handlerIface} {

    private static final CvpEventBusSubject SUBJECT =
            CvpEventBusSubject.of("${subject.trim()}");

    @Override
    public Class<OrderCreatedEvent> payloadType() {
        return OrderCreatedEvent.class;
    }

    @Override
    ${handleSig} {
${handleBody}
    }

    @Override
    public CvpEventHandlerDefinition.HandlerType getHandlerType() {
        return CvpEventHandlerDefinition.HandlerType.${broker};
    }

    @Override
    public CvpEventBusSubject getSubject() {
        return SUBJECT;
    }

    @Override
    public CvpHandlerConfigCustomizer<${customizerType}> getConfigCustomizer() {
${customizerBlock}
    }
}`;
  }, [broker, subject, dlqSubject, durable, streamName, durableName, queueGroup, groupId, concurrency, maxDeliver, ackWaitSeconds]);

  const handleCopy = async () => {
    await navigator.clipboard.writeText(generatedJava);
    setCopied(true);
    window.setTimeout(() => setCopied(false), 1800);
  };

  return (
    <div className="space-y-6">
      <div>
        <h2 className="text-lg font-semibold text-slate-900">
          HandlerConfigCustomizer Workbench
        </h2>
        <p className="text-sm text-slate-600">
          Test <code className="text-xs text-slate-800">CvpEventBusSubject</code> translation and Lombok <code className="text-xs text-slate-800">@Builder</code> constraints across NATS, Kafka, and Console customizers.
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-12 gap-6 items-start">
        {/* Controls Panel */}
        <div className="lg:col-span-5 rounded-lg border border-slate-200 bg-white p-5 space-y-4">
          <div>
            <label className="block text-xs font-medium text-slate-700 mb-1.5">Broker Adapter</label>
            <div className="grid grid-cols-3 gap-1 rounded-lg bg-slate-100 p-1">
              {(['NATS', 'KAFKA', 'CONSOLE'] as const).map((type) => (
                <button
                  key={type}
                  type="button"
                  onClick={() => setBroker(type)}
                  className={`py-1.5 text-xs font-medium rounded-md transition-colors ${
                    broker === type
                      ? 'bg-white text-slate-900 shadow-xs'
                      : 'text-slate-600 hover:text-slate-900'
                  }`}
                >
                  {type}
                </button>
              ))}
            </div>
          </div>

          <div>
            <label htmlFor="subject-input" className="block text-xs font-medium text-slate-700 mb-1">
              CvpEventBusSubject (canonicalName)
            </label>
            <input
              id="subject-input"
              type="text"
              value={subject}
              onChange={(e) => setSubject(e.target.value)}
              className="w-full rounded-md border border-slate-200 px-3 py-2 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
            />
          </div>

          <div>
            <label htmlFor="dlq-input" className="block text-xs font-medium text-slate-700 mb-1">
              Optional DLQ Subject
            </label>
            <input
              id="dlq-input"
              type="text"
              value={dlqSubject}
              onChange={(e) => setDlqSubject(e.target.value)}
              placeholder="cvp.orders.dlq"
              className="w-full rounded-md border border-slate-200 px-3 py-2 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
            />
          </div>

          <div className="flex items-center justify-between border-t border-slate-100 pt-3">
            <div>
              <span className="block text-xs font-medium text-slate-800">Durable Consumer</span>
              <span className="text-[11px] text-slate-500">
                {durable ? 'At-least-once with explicit AckContext' : 'Fire-and-forget at-most-once'}
              </span>
            </div>
            <button
              type="button"
              role="switch"
              aria-checked={durable}
              onClick={() => setDurable(!durable)}
              className={`relative inline-flex h-6 w-11 items-center rounded-full transition-colors ${
                durable ? 'bg-blue-600' : 'bg-slate-200'
              }`}
            >
              <span
                className={`inline-block h-4 w-4 transform rounded-full bg-white transition-transform ${
                  durable ? 'translate-x-6' : 'translate-x-1'
                }`}
              />
            </button>
          </div>

          {broker === 'NATS' && durable && (
            <div className="grid grid-cols-2 gap-3 pt-1">
              <div>
                <label htmlFor="stream-input" className="block text-xs font-medium text-slate-700 mb-1">
                  Stream Name
                </label>
                <input
                  id="stream-input"
                  type="text"
                  value={streamName}
                  onChange={(e) => setStreamName(e.target.value)}
                  className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                />
              </div>
              <div>
                <label htmlFor="durable-input" className="block text-xs font-medium text-slate-700 mb-1">
                  Durable Name
                </label>
                <input
                  id="durable-input"
                  type="text"
                  value={durableName}
                  onChange={(e) => setDurableName(e.target.value)}
                  className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                />
              </div>
              <div>
                <label htmlFor="max-deliver" className="block text-xs font-medium text-slate-700 mb-1">
                  Max Deliver
                </label>
                <input
                  id="max-deliver"
                  type="number"
                  min={1}
                  value={maxDeliver}
                  onChange={(e) => setMaxDeliver(Number(e.target.value))}
                  className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                />
              </div>
              <div>
                <label htmlFor="ack-wait" className="block text-xs font-medium text-slate-700 mb-1">
                  Ack Wait (s)
                </label>
                <input
                  id="ack-wait"
                  type="number"
                  min={1}
                  value={ackWaitSeconds}
                  onChange={(e) => setAckWaitSeconds(Number(e.target.value))}
                  className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                />
              </div>
            </div>
          )}

          {broker === 'NATS' && !durable && (
            <div>
              <label htmlFor="queue-group" className="block text-xs font-medium text-slate-700 mb-1">
                NATS Core Queue Group
              </label>
              <input
                id="queue-group"
                type="text"
                value={queueGroup}
                onChange={(e) => setQueueGroup(e.target.value)}
                className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
              />
            </div>
          )}

          {broker === 'KAFKA' && durable && (
            <div>
              <label htmlFor="group-id" className="block text-xs font-medium text-slate-700 mb-1">
                Kafka Consumer Group ID
              </label>
              <input
                id="group-id"
                type="text"
                value={groupId}
                onChange={(e) => setGroupId(e.target.value)}
                className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
              />
            </div>
          )}

          <div>
            <label htmlFor="concurrency-input" className="block text-xs font-medium text-slate-700 mb-1">
              Worker Concurrency (Virtual Threads)
            </label>
            <input
              id="concurrency-input"
              type="number"
              min={1}
              max={64}
              value={concurrency}
              onChange={(e) => setConcurrency(Number(e.target.value))}
              className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
            />
          </div>

          {/* Validation Summary */}
          <div className="border-t border-slate-100 pt-3 text-xs space-y-1.5">
            <div className="flex items-center justify-between">
              <span className="text-slate-500">Resolved Destination</span>
              <span className="font-mono font-medium text-slate-900">{validation.resolvedDestination || '—'}</span>
            </div>
            <div className="flex items-center justify-between">
              <span className="text-slate-500">apply() Validation</span>
              <span className={validation.valid ? 'font-medium text-emerald-700' : 'font-medium text-red-600'}>
                {validation.valid ? 'Valid' : `${validation.errors.length} error(s)`}
              </span>
            </div>
            {validation.errors.length > 0 && (
              <ul className="mt-2 space-y-1 text-red-600 list-disc pl-4">
                {validation.errors.map((err) => (
                  <li key={err}>{err}</li>
                ))}
              </ul>
            )}
          </div>
        </div>

        {/* Generated Java Code Panel */}
        <div className="lg:col-span-7 rounded-lg border border-slate-200 bg-white overflow-hidden">
          <div className="flex items-center justify-between gap-4 border-b border-slate-200 bg-slate-50 px-4 py-2.5">
            <span className="text-xs font-mono text-slate-700">
              OrderCreatedHandler.java · {broker} customizer
            </span>
            <button
              type="button"
              onClick={handleCopy}
              className="inline-flex items-center gap-1.5 rounded-md border border-slate-200 bg-white px-2.5 py-1 text-xs font-medium text-slate-700 hover:bg-slate-100 transition-colors whitespace-nowrap"
            >
              {copied ? <Check className="h-3.5 w-3.5 text-emerald-600" /> : <Copy className="h-3.5 w-3.5" />}
              {copied ? 'Copied' : 'Copy Java'}
            </button>
          </div>
          <div className="p-4 overflow-x-auto">
            <pre className="text-xs leading-relaxed font-mono text-slate-800 whitespace-pre">
              {generatedJava}
            </pre>
          </div>
        </div>
      </div>
    </div>
  );
}
