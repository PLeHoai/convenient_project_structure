import { useMemo, useState } from 'react';
import { Check, Copy } from 'lucide-react';
import type { ContentModeType, IdempotencyStoreChoice } from '../types';

export function SpringYamlView() {
  const [sourceUri, setSourceUri] = useState<string>('urn:convpack:order-service');
  const [contentMode, setContentMode] = useState<ContentModeType>('BINARY');
  const [idempotencyType, setIdempotencyType] = useState<IdempotencyStoreChoice>('NATS_KV');
  const [idempotencyTtl, setIdempotencyTtl] = useState<string>('24h');
  const [natsKvBucket, setNatsKvBucket] = useState<string>('cvp_eventbus_idempotency');
  const [redisKeyPrefix, setRedisKeyPrefix] = useState<string>('cvp:eventbus:idem:');
  const [natsUrl, setNatsUrl] = useState<string>('nats://localhost:4222');
  const [connectionName, setConnectionName] = useState<string>('order-service-eventbus-v2');
  const [storageType, setStorageType] = useState<'File' | 'Memory'>('File');
  const [ackWaitSeconds, setAckWaitSeconds] = useState<number>(30);
  const [nakDelaySeconds, setNakDelaySeconds] = useState<number>(2);
  const [heartbeatSeconds, setHeartbeatSeconds] = useState<number>(10);
  const [drainSeconds, setDrainSeconds] = useState<number>(15);
  const [copied, setCopied] = useState<boolean>(false);

  const yamlOutput = useMemo(() => {
    return `cvp:
  eventbus:
    enabled: true
    cloudevents:
      source: ${sourceUri}
      content-mode: ${contentMode}
    idempotency:
      # IN_MEMORY (default) | NATS_KV | REDIS (overridden by CvpEventBusIdempotencyCustomStore)
      type: ${idempotencyType}
      default-ttl: ${idempotencyTtl}
      nats-kv-bucket: ${natsKvBucket}
      redis-key-prefix: ${redisKeyPrefix}
    nats:
      enabled: true
      servers:
        - ${natsUrl}
      connection-name: ${connectionName}
      connection-timeout: 10s
      reconnect-wait: 2s
      max-reconnects: -1
      default-stream-storage-type: ${storageType}
      ack-wait: ${ackWaitSeconds}s
      nak-delay: ${nakDelaySeconds}s
      fetch-timeout: 500ms
      batch-window: 50ms
      heartbeat-interval: ${heartbeatSeconds}s
      consumer-regen-backoff: 500ms
      shutdown-drain-timeout: ${drainSeconds}s`;
  }, [
    sourceUri,
    contentMode,
    idempotencyType,
    idempotencyTtl,
    natsKvBucket,
    redisKeyPrefix,
    natsUrl,
    connectionName,
    storageType,
    ackWaitSeconds,
    nakDelaySeconds,
    heartbeatSeconds,
    drainSeconds,
  ]);

  const handleCopy = async () => {
    await navigator.clipboard.writeText(yamlOutput);
    setCopied(true);
    window.setTimeout(() => setCopied(false), 1800);
  };

  return (
    <div className="space-y-6">
      <div>
        <h2 className="text-lg font-semibold text-slate-900">
          Spring Boot v2 Configuration Generator
        </h2>
        <p className="text-sm text-slate-600">
          Produces validated <code className="text-xs text-slate-800">application.yaml</code> bindings for{' '}
          <code className="text-xs text-slate-800">EventBusV2Properties</code> under{' '}
          <code className="text-xs text-slate-800">cvp.eventbus</code>.
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-12 gap-6 items-start">
        <div className="lg:col-span-5 rounded-lg border border-slate-200 bg-white p-5 space-y-4">
          <div>
            <label htmlFor="yaml-source" className="block text-xs font-medium text-slate-700 mb-1">
              CloudEvents Source URI
            </label>
            <input
              id="yaml-source"
              type="text"
              value={sourceUri}
              onChange={(e) => setSourceUri(e.target.value)}
              className="w-full rounded-md border border-slate-200 px-3 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
            />
          </div>

          <div>
            <span className="block text-xs font-medium text-slate-700 mb-1.5">Content Mode</span>
            <div className="grid grid-cols-2 gap-1 rounded-lg bg-slate-100 p-1">
              {(['BINARY', 'STRUCTURED'] as const).map((m) => (
                <button
                  key={m}
                  type="button"
                  onClick={() => setContentMode(m)}
                  className={`py-1.5 text-xs font-medium rounded-md transition-colors ${
                    contentMode === m
                      ? 'bg-white text-slate-900 shadow-xs'
                      : 'text-slate-600 hover:text-slate-900'
                  }`}
                >
                  {m}
                </button>
              ))}
            </div>
          </div>

          <div>
            <span className="block text-xs font-medium text-slate-700 mb-1.5">
              Built-in Idempotency Store Backend
            </span>
            <div className="grid grid-cols-3 gap-1 rounded-lg bg-slate-100 p-1">
              {(['IN_MEMORY', 'NATS_KV', 'REDIS'] as const).map((store) => (
                <button
                  key={store}
                  type="button"
                  onClick={() => setIdempotencyType(store)}
                  className={`py-1.5 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
                    idempotencyType === store
                      ? 'bg-white text-slate-900 shadow-xs'
                      : 'text-slate-600 hover:text-slate-900'
                  }`}
                >
                  {store}
                </button>
              ))}
            </div>
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <label htmlFor="yaml-ttl" className="block text-xs font-medium text-slate-700 mb-1">
                Default Idempotency TTL
              </label>
              <input
                id="yaml-ttl"
                type="text"
                value={idempotencyTtl}
                onChange={(e) => setIdempotencyTtl(e.target.value)}
                className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
              />
            </div>
            <div>
              <label htmlFor="yaml-bucket" className="block text-xs font-medium text-slate-700 mb-1">
                {idempotencyType === 'REDIS' ? 'Redis Key Prefix' : 'NATS KV Bucket'}
              </label>
              <input
                id="yaml-bucket"
                type="text"
                value={idempotencyType === 'REDIS' ? redisKeyPrefix : natsKvBucket}
                onChange={(e) =>
                  idempotencyType === 'REDIS'
                    ? setRedisKeyPrefix(e.target.value)
                    : setNatsKvBucket(e.target.value)
                }
                className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
              />
            </div>
          </div>

          <div>
            <label htmlFor="yaml-nats-url" className="block text-xs font-medium text-slate-700 mb-1">
              NATS Server URL
            </label>
            <input
              id="yaml-nats-url"
              type="text"
              value={natsUrl}
              onChange={(e) => setNatsUrl(e.target.value)}
              className="w-full rounded-md border border-slate-200 px-3 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
            />
          </div>

          <div>
            <label htmlFor="yaml-conn-name" className="block text-xs font-medium text-slate-700 mb-1">
              NATS Connection Name
            </label>
            <input
              id="yaml-conn-name"
              type="text"
              value={connectionName}
              onChange={(e) => setConnectionName(e.target.value)}
              className="w-full rounded-md border border-slate-200 px-3 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
            />
          </div>

          <div className="grid grid-cols-3 gap-3">
            <div>
              <label htmlFor="yaml-ack" className="block text-xs font-medium text-slate-700 mb-1">
                Ack Wait (s)
              </label>
              <input
                id="yaml-ack"
                type="number"
                min={1}
                value={ackWaitSeconds}
                onChange={(e) => setAckWaitSeconds(Number(e.target.value))}
                className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
              />
            </div>
            <div>
              <label htmlFor="yaml-nak" className="block text-xs font-medium text-slate-700 mb-1">
                NAK Delay (s)
              </label>
              <input
                id="yaml-nak"
                type="number"
                min={0}
                value={nakDelaySeconds}
                onChange={(e) => setNakDelaySeconds(Number(e.target.value))}
                className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
              />
            </div>
            <div>
              <label htmlFor="yaml-hb" className="block text-xs font-medium text-slate-700 mb-1">
                Heartbeat (s)
              </label>
              <input
                id="yaml-hb"
                type="number"
                min={1}
                value={heartbeatSeconds}
                onChange={(e) => setHeartbeatSeconds(Number(e.target.value))}
                className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
              />
            </div>
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <span className="block text-xs font-medium text-slate-700 mb-1.5">Default Storage</span>
              <div className="grid grid-cols-2 gap-1 rounded-lg bg-slate-100 p-1">
                {(['File', 'Memory'] as const).map((st) => (
                  <button
                    key={st}
                    type="button"
                    onClick={() => setStorageType(st)}
                    className={`py-1 text-xs font-medium rounded-md transition-colors ${
                      storageType === st
                        ? 'bg-white text-slate-900 shadow-xs'
                        : 'text-slate-600 hover:text-slate-900'
                    }`}
                  >
                    {st}
                  </button>
                ))}
              </div>
            </div>
            <div>
              <label htmlFor="yaml-drain" className="block text-xs font-medium text-slate-700 mb-1">
                Drain Timeout (s)
              </label>
              <input
                id="yaml-drain"
                type="number"
                min={1}
                value={drainSeconds}
                onChange={(e) => setDrainSeconds(Number(e.target.value))}
                className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
              />
            </div>
          </div>
        </div>

        <div className="lg:col-span-7 rounded-lg border border-slate-200 bg-white overflow-hidden">
          <div className="flex items-center justify-between gap-4 border-b border-slate-200 bg-slate-50 px-4 py-2.5">
            <span className="text-xs font-mono text-slate-700">application.yaml (EventBusV2Properties)</span>
            <button
              type="button"
              onClick={handleCopy}
              className="inline-flex items-center gap-1.5 rounded-md border border-slate-200 bg-white px-2.5 py-1 text-xs font-medium text-slate-700 hover:bg-slate-100 transition-colors whitespace-nowrap"
            >
              {copied ? (
                <Check className="h-3.5 w-3.5 text-emerald-600" />
              ) : (
                <Copy className="h-3.5 w-3.5" />
              )}
              {copied ? 'Copied' : 'Copy YAML'}
            </button>
          </div>
          <div className="p-4 overflow-x-auto">
            <pre className="text-xs leading-relaxed font-mono text-slate-800 whitespace-pre">
              {yamlOutput}
            </pre>
          </div>
        </div>
      </div>
    </div>
  );
}
