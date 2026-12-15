import { useMemo, useState } from 'react';
import { Check, Copy } from 'lucide-react';
import { NATS_RAW_EVENT_ID_HEADER } from '../lib/v2Codegen';
import type { SerializerChoice, WireModeChoice } from '../types';

export function CloudEventsWireView() {
  const [wireMode, setWireMode] = useState<WireModeChoice>('BINARY');
  const [serializer, setSerializer] = useState<SerializerChoice>('PROTOBUF');
  const [source, setSource] = useState<string>('urn:convpack:order-service');
  const [eventType, setEventType] = useState<string>('com.convpack.orders.created.v1');
  const [durableName, setDurableName] = useState<string>('order-billing-worker');
  const [correlationId, setCorrelationId] = useState<string>('corr-8f92a1');
  const [traceparent, setTraceparent] = useState<string>(
    '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'
  );
  const [tenantId, setTenantId] = useState<string>('tenant-apac-01');
  const [copied, setCopied] = useState<boolean>(false);

  const wireData = useMemo(() => {
    const eventId = '0195f742-6a12-7c90-b410-8e4c2a19d0f2';
    const time = '2026-12-11T09:15:00Z';
    const dataContentType =
      serializer === 'PROTOBUF' ? 'application/protobuf' : 'application/json';
    const structuredContentType =
      serializer === 'PROTOBUF'
        ? 'application/cloudevents+protobuf'
        : 'application/cloudevents+json';
    const dataSchema =
      serializer === 'PROTOBUF'
        ? 'urn:protobuf:convpack.events.v1.OrderCreatedEvent'
        : null;

    let headers: Array<{ name: string; value: string }>;
    if (wireMode === 'RAW') {
      headers = [
        { name: NATS_RAW_EVENT_ID_HEADER, value: eventId },
        { name: 'Nats-Msg-Id', value: eventId },
        { name: 'Content-Type', value: 'application/octet-stream' },
      ];
    } else if (wireMode === 'BINARY') {
      headers = [
        { name: 'ce-specversion', value: '1.0' },
        { name: 'ce-id', value: eventId },
        { name: 'ce-source', value: source },
        { name: 'ce-type', value: eventType },
        { name: 'ce-time', value: time },
        ...(dataSchema ? [{ name: 'ce-dataschema', value: dataSchema }] : []),
        { name: 'Content-Type', value: dataContentType },
        { name: 'Nats-Msg-Id', value: eventId },
        ...(correlationId ? [{ name: 'ce-correlationid', value: correlationId }] : []),
        ...(traceparent ? [{ name: 'ce-traceparent', value: traceparent }] : []),
        ...(tenantId ? [{ name: 'ce-tenantid', value: tenantId }] : []),
      ];
    } else {
      headers = [
        { name: 'Content-Type', value: structuredContentType },
        { name: 'Nats-Msg-Id', value: eventId },
      ];
    }

    let bodyPreview: string;
    if (wireMode === 'RAW') {
      bodyPreview = `# RawEvent(eventId="${eventId}", data=byte[])
# Delivered directly to CvpEventHandler#handleRaw(List<RawEvent>) when useCloudEvent() == false
# Zero CloudEvents envelope parsing overhead; ${NATS_RAW_EVENT_ID_HEADER} or Nats-Msg-Id provides stable eventId
<raw opaque payload bytes: 68 bytes>
# Note: On DLQ routing, Nats-Msg-Id is stripped so JetStream never deduplicates the DLQ entry`;
    } else if (wireMode === 'BINARY' && serializer === 'PROTOBUF') {
      bodyPreview = `# Binary Protobuf wire payload (OrderCreatedEvent from root ./proto/order_events.proto)
# Compiled at build time by cvp-proto & decoded via cached ProtoParserRegistry
order_id: "ord-1001"
customer_id: "cust-42"
total_amount_cents: 2599
currency: "USD"
items {
  sku: "SKU-ABC"
  quantity: 2
  unit_price_cents: 1299
}
created_at_epoch_millis: 1735000000000`;
    } else if (wireMode === 'BINARY' && serializer === 'JSON') {
      bodyPreview = JSON.stringify(
        {
          orderId: 'ord-1001',
          customerId: 'cust-42',
          totalAmountCents: 2599,
          currency: 'USD',
          items: [{ sku: 'SKU-ABC', quantity: 2, unitPriceCents: 1299 }],
        },
        null,
        2
      );
    } else if (wireMode === 'STRUCTURED' && serializer === 'PROTOBUF') {
      bodyPreview = `# io.cloudevents.v1.CloudEvent (application/cloudevents+protobuf)
id: "${eventId}"
source: "${source}"
spec_version: "1.0"
type: "${eventType}"
attributes { key: "datacontenttype" value { ce_string: "${dataContentType}" } }
attributes { key: "dataschema" value { ce_uri: "${dataSchema}" } }
attributes { key: "correlationid" value { ce_string: "${correlationId}" } }
attributes { key: "traceparent" value { ce_string: "${traceparent}" } }
attributes { key: "tenantid" value { ce_string: "${tenantId}" } }
binary_data: <OrderCreatedEvent proto3 bytes>`;
    } else {
      bodyPreview = JSON.stringify(
        {
          specversion: '1.0',
          id: eventId,
          source,
          type: eventType,
          time,
          datacontenttype: dataContentType,
          correlationid: correlationId || undefined,
          traceparent: traceparent || undefined,
          tenantid: tenantId || undefined,
          data: {
            orderId: 'ord-1001',
            customerId: 'cust-42',
            totalAmountCents: 2599,
            currency: 'USD',
          },
        },
        null,
        2
      );
    }

    const mdc = [
      { key: 'ce_id', value: wireMode === 'RAW' ? '(batch-scope)' : eventId },
      { key: 'ce_source', value: wireMode === 'RAW' ? durableName || 'order-billing-worker' : source },
      { key: 'ce_type', value: wireMode === 'RAW' ? 'cvp.orders.created[batch=1]' : eventType },
      { key: 'correlationid', value: wireMode === 'RAW' ? '(unset)' : correlationId || '(unset)' },
      { key: 'traceparent', value: wireMode === 'RAW' ? '(unset)' : traceparent || '(unset)' },
    ];

    const idempotencyKey = `${durableName.trim() || 'order-billing-worker'}::${eventId}`;
    const idempotencyPhases = [
      { phase: 'Initial Check', value: 'null | "0"', action: 'Eligible to process — proceed to Phase 1' },
      { phase: 'Phase 1 (Before handle)', value: '"0"', action: 'markInProgress(key, ttl) written before handler runs' },
      { phase: 'Phase 2 (Before ACK)', value: '"1"', action: 'markProcessed(key, ttl) written only for returned ACK items' },
      { phase: 'Duplicate Redelivery', value: '"1"', action: 'Skip handler invocation & immediately send broker ACK' },
    ];

    return { headers, bodyPreview, mdc, idempotencyKey, idempotencyPhases };
  }, [wireMode, serializer, source, eventType, durableName, correlationId, traceparent, tenantId]);

  const handleCopyBody = async () => {
    await navigator.clipboard.writeText(wireData.bodyPreview);
    setCopied(true);
    window.setTimeout(() => setCopied(false), 1800);
  };

  return (
    <div className="space-y-6">
      <div>
        <h2 className="text-lg font-semibold text-slate-900">
          CloudEvents v1.0 &amp; RawEvent NATS Wire Binding
        </h2>
        <p className="text-sm text-slate-600">
          Inspect how <code className="text-xs text-slate-800">NatsCloudEventCodec</code> maps headers, payloads, SLF4J MDC, and two-phase{' '}
          <code className="text-xs text-slate-800">&quot;0&quot; → &quot;1&quot;</code> idempotency records across Binary, Structured, and RawEvent modes.
        </p>
      </div>

      {/* Mode & Serializer Controls */}
      <div className="rounded-lg border border-slate-200 bg-white p-5 space-y-4">
        <div className="flex flex-wrap items-center gap-6">
          <div>
            <span className="block text-xs font-medium text-slate-700 mb-1.5">Wire Envelope Mode</span>
            <div className="inline-flex items-center gap-1 rounded-lg bg-slate-100 p-1">
              {(
                [
                  { id: 'BINARY', label: 'CloudEvents Binary (Default)' },
                  { id: 'STRUCTURED', label: 'CloudEvents Structured' },
                  { id: 'RAW', label: 'RawEvent (byte[])' },
                ] as const
              ).map((mode) => (
                <button
                  key={mode.id}
                  type="button"
                  onClick={() => setWireMode(mode.id)}
                  className={`px-3 py-1 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
                    wireMode === mode.id
                      ? 'bg-white text-slate-900 shadow-xs'
                      : 'text-slate-600 hover:text-slate-900'
                  }`}
                >
                  {mode.label}
                </button>
              ))}
            </div>
          </div>

          {wireMode !== 'RAW' && (
            <div>
              <span className="block text-xs font-medium text-slate-700 mb-1.5">Payload Serializer</span>
              <div className="inline-flex items-center gap-1 rounded-lg bg-slate-100 p-1">
                {(['PROTOBUF', 'JSON'] as const).map((ser) => (
                  <button
                    key={ser}
                    type="button"
                    onClick={() => setSerializer(ser)}
                    className={`px-3 py-1 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
                      serializer === ser
                        ? 'bg-white text-slate-900 shadow-xs'
                        : 'text-slate-600 hover:text-slate-900'
                    }`}
                  >
                    {ser === 'PROTOBUF' ? 'Protobuf (./proto)' : 'JSON (Jackson 3)'}
                  </button>
                ))}
              </div>
            </div>
          )}
        </div>

        <div className="grid grid-cols-1 md:grid-cols-3 gap-3 border-t border-slate-100 pt-4">
          <div>
            <label htmlFor="ce-durable" className="block text-xs font-medium text-slate-700 mb-1">
              Consumer Durable Scope
            </label>
            <input
              id="ce-durable"
              type="text"
              value={durableName}
              onChange={(e) => setDurableName(e.target.value)}
              className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
            />
          </div>
          {wireMode !== 'RAW' && (
            <>
              <div>
                <label htmlFor="ce-source" className="block text-xs font-medium text-slate-700 mb-1">
                  ce-source
                </label>
                <input
                  id="ce-source"
                  type="text"
                  value={source}
                  onChange={(e) => setSource(e.target.value)}
                  className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                />
              </div>
              <div>
                <label htmlFor="ce-type" className="block text-xs font-medium text-slate-700 mb-1">
                  ce-type
                </label>
                <input
                  id="ce-type"
                  type="text"
                  value={eventType}
                  onChange={(e) => setEventType(e.target.value)}
                  className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                />
              </div>
              <div>
                <label htmlFor="ce-corr" className="block text-xs font-medium text-slate-700 mb-1">
                  correlationid
                </label>
                <input
                  id="ce-corr"
                  type="text"
                  value={correlationId}
                  onChange={(e) => setCorrelationId(e.target.value)}
                  className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                />
              </div>
              <div>
                <label htmlFor="ce-trace" className="block text-xs font-medium text-slate-700 mb-1">
                  W3C traceparent
                </label>
                <input
                  id="ce-trace"
                  type="text"
                  value={traceparent}
                  onChange={(e) => setTraceparent(e.target.value)}
                  className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                />
              </div>
              <div>
                <label htmlFor="ce-tenant" className="block text-xs font-medium text-slate-700 mb-1">
                  tenantid
                </label>
                <input
                  id="ce-tenant"
                  type="text"
                  value={tenantId}
                  onChange={(e) => setTenantId(e.target.value)}
                  className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                />
              </div>
            </>
          )}
        </div>
      </div>

      {/* Wire Headers + Payload Grid */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-6 items-start">
        <div className="lg:col-span-5 space-y-6">
          <div className="rounded-lg border border-slate-200 bg-white overflow-hidden">
            <div className="border-b border-slate-200 bg-slate-50 px-4 py-2.5 text-xs font-medium text-slate-700">
              NATS Transport Headers ({wireData.headers.length})
            </div>
            <table className="w-full text-left border-collapse">
              <tbody className="divide-y divide-slate-100 text-xs font-mono">
                {wireData.headers.map((h) => (
                  <tr key={h.name}>
                    <td className="py-2 px-4 text-slate-500 whitespace-nowrap">{h.name}</td>
                    <td className="py-2 px-4 text-slate-900 break-all">{h.value}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="rounded-lg border border-slate-200 bg-white overflow-hidden">
            <div className="border-b border-slate-200 bg-slate-50 px-4 py-2.5 text-xs font-medium text-slate-700">
              SLF4J MDC Context (EventMdcContext)
            </div>
            <table className="w-full text-left border-collapse">
              <tbody className="divide-y divide-slate-100 text-xs font-mono">
                {wireData.mdc.map((m) => (
                  <tr key={m.key}>
                    <td className="py-2 px-4 text-slate-500 whitespace-nowrap">{m.key}</td>
                    <td className="py-2 px-4 text-slate-900 break-all">{m.value}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="lg:col-span-7 space-y-6">
          <div className="rounded-lg border border-slate-200 bg-white overflow-hidden">
            <div className="flex items-center justify-between gap-4 border-b border-slate-200 bg-slate-50 px-4 py-2.5">
              <span className="text-xs font-mono text-slate-700">
                Wire Body · {wireMode} {wireMode !== 'RAW' ? `· ${serializer}` : ''}
              </span>
              <button
                type="button"
                onClick={handleCopyBody}
                className="inline-flex items-center gap-1.5 rounded-md border border-slate-200 bg-white px-2.5 py-1 text-xs font-medium text-slate-700 hover:bg-slate-100 transition-colors whitespace-nowrap"
              >
                {copied ? (
                  <Check className="h-3.5 w-3.5 text-emerald-600" />
                ) : (
                  <Copy className="h-3.5 w-3.5" />
                )}
                {copied ? 'Copied' : 'Copy Body'}
              </button>
            </div>
            <div className="p-4 overflow-x-auto">
              <pre className="text-xs leading-relaxed font-mono text-slate-800 whitespace-pre">
                {wireData.bodyPreview}
              </pre>
            </div>
          </div>

          <div className="rounded-lg border border-slate-200 bg-white overflow-hidden">
            <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-200 bg-slate-50 px-4 py-2.5">
              <span className="text-xs font-medium text-slate-700">
                Two-Phase Idempotency Record (CvpEventBusIdempotencyStore)
              </span>
              <span className="text-[11px] font-mono text-slate-500 truncate">
                key: {wireData.idempotencyKey}
              </span>
            </div>
            <table className="w-full text-left border-collapse">
              <thead>
                <tr className="border-b border-slate-200 text-xs font-medium text-slate-500">
                  <th className="py-2 px-4 whitespace-nowrap">Lifecycle Phase</th>
                  <th className="py-2 px-4 whitespace-nowrap">Stored Value</th>
                  <th className="py-2 px-4">Manager Behavior</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 text-xs">
                {wireData.idempotencyPhases.map((step) => (
                  <tr key={step.phase}>
                    <td className="py-2 px-4 font-medium text-slate-900 whitespace-nowrap">
                      {step.phase}
                    </td>
                    <td className="py-2 px-4 font-mono text-blue-700 whitespace-nowrap">
                      {step.value}
                    </td>
                    <td className="py-2 px-4 text-slate-600">{step.action}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </div>
  );
}
