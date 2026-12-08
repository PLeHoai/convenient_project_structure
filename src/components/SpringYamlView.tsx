import { useMemo, useState } from 'react';
import { Check, Copy } from 'lucide-react';
import type { ContentModeType } from '../types';

export function SpringYamlView() {
  const [defaultBroker, setDefaultBroker] = useState<'NATS' | 'CONSOLE'>('NATS');
  const [sourceUri, setSourceUri] = useState<string>('urn:convpack:order-service');
  const [contentMode, setContentMode] = useState<ContentModeType>('BINARY');
  const [natsUrl, setNatsUrl] = useState<string>('nats://localhost:4222');
  const [connectionName, setConnectionName] = useState<string>('order-service-eventbus');
  const [storageType, setStorageType] = useState<'File' | 'Memory'>('File');
  const [drainSeconds, setDrainSeconds] = useState<number>(15);
  const [copied, setCopied] = useState<boolean>(false);

  const yamlOutput = useMemo(() => {
    return `cvp:
  eventbus:
    enabled: true
    default-broker: ${defaultBroker}
    cloudevents:
      source: ${sourceUri}
      content-mode: ${contentMode}
    nats:
      enabled: ${defaultBroker === 'NATS'}
      servers:
        - ${natsUrl}
      connection-name: ${connectionName}
      connection-timeout: 10s
      reconnect-wait: 2s
      max-reconnects: -1
      default-stream-storage-type: ${storageType}
      shutdown-drain-timeout: ${drainSeconds}s
    console:
      enabled: true`;
  }, [defaultBroker, sourceUri, contentMode, natsUrl, connectionName, storageType, drainSeconds]);

  const handleCopy = async () => {
    await navigator.clipboard.writeText(yamlOutput);
    setCopied(true);
    window.setTimeout(() => setCopied(false), 1800);
  };

  return (
    <div className="space-y-6">
      <div>
        <h2 className="text-lg font-semibold text-slate-900">
          Spring Boot Configuration Generator
        </h2>
        <p className="text-sm text-slate-600">
          Produces validated <code className="text-xs text-slate-800">application.yaml</code> bindings for <code className="text-xs text-slate-800">EventBusProperties</code> under <code className="text-xs text-slate-800">cvp.eventbus</code>.
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-12 gap-6 items-start">
        <div className="lg:col-span-5 rounded-lg border border-slate-200 bg-white p-5 space-y-4">
          <div>
            <span className="block text-xs font-medium text-slate-700 mb-1.5">Default Broker</span>
            <div className="grid grid-cols-2 gap-1 rounded-lg bg-slate-100 p-1">
              {(['NATS', 'CONSOLE'] as const).map((b) => (
                <button
                  key={b}
                  type="button"
                  onClick={() => setDefaultBroker(b)}
                  className={`py-1.5 text-xs font-medium rounded-md transition-colors ${
                    defaultBroker === b
                      ? 'bg-white text-slate-900 shadow-xs'
                      : 'text-slate-600 hover:text-slate-900'
                  }`}
                >
                  {b}
                </button>
              ))}
            </div>
          </div>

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

          <div className="grid grid-cols-2 gap-3">
            <div>
              <span className="block text-xs font-medium text-slate-700 mb-1.5">JetStream Storage</span>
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
            <span className="text-xs font-mono text-slate-700">application.yaml</span>
            <button
              type="button"
              onClick={handleCopy}
              className="inline-flex items-center gap-1.5 rounded-md border border-slate-200 bg-white px-2.5 py-1 text-xs font-medium text-slate-700 hover:bg-slate-100 transition-colors whitespace-nowrap"
            >
              {copied ? <Check className="h-3.5 w-3.5 text-emerald-600" /> : <Copy className="h-3.5 w-3.5" />}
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
