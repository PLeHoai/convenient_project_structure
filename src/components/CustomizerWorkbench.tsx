import { useMemo, useState } from 'react';
import { AlertTriangle, Check, CheckCircle2, Copy, XCircle } from 'lucide-react';
import {
  DEFAULT_HANDLER_STATE,
  DEFAULT_STREAM_STATE,
  generateV2HandlerCode,
  generateV2StreamInitializerCode,
  validateHandlerConfig,
  validateStreamInitializerConfig,
  type V2HandlerWorkbenchState,
  type V2StreamInitializerState,
} from '../lib/v2Codegen';

type WorkbenchTab = 'handler' | 'stream';

export function CustomizerWorkbench() {
  const [activeTab, setActiveTab] = useState<WorkbenchTab>('handler');
  const [handlerState, setHandlerState] = useState<V2HandlerWorkbenchState>(DEFAULT_HANDLER_STATE);
  const [streamState, setStreamState] = useState<V2StreamInitializerState>(DEFAULT_STREAM_STATE);
  const [copied, setCopied] = useState<boolean>(false);

  const notices = useMemo(
    () =>
      activeTab === 'handler'
        ? validateHandlerConfig(handlerState)
        : validateStreamInitializerConfig(streamState),
    [activeTab, handlerState, streamState]
  );

  const generatedCode = useMemo(
    () =>
      activeTab === 'handler'
        ? generateV2HandlerCode(handlerState)
        : generateV2StreamInitializerCode(streamState),
    [activeTab, handlerState, streamState]
  );

  const handleCopy = async () => {
    await navigator.clipboard.writeText(generatedCode);
    setCopied(true);
    window.setTimeout(() => setCopied(false), 1800);
  };

  const fileHeaderName =
    activeTab === 'handler'
      ? `${handlerState.className.trim() || 'CustomEventHandler'}.java`
      : `${streamState.className.trim() || 'OrdersDurableStreamInitializer'}.java`;

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <h2 className="text-lg font-semibold text-slate-900">
            v2 Customizer &amp; Stream Initializer Builder
          </h2>
          <p className="text-sm text-slate-600">
            Generate declarative Java 21 Spring beans using{' '}
            <code className="text-xs text-slate-800">CvpNatsHandlerConfigCustomizer</code> and{' '}
            <code className="text-xs text-slate-800">CvpEventBusDurableStreamInitializer</code>.
          </p>
        </div>

        <div className="inline-flex items-center gap-1 rounded-lg bg-slate-100 p-1">
          <button
            type="button"
            onClick={() => setActiveTab('handler')}
            className={`px-3 py-1.5 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
              activeTab === 'handler'
                ? 'bg-white text-slate-900 shadow-xs'
                : 'text-slate-600 hover:text-slate-900'
            }`}
          >
            Handler &amp; Consumer Customizer
          </button>
          <button
            type="button"
            onClick={() => setActiveTab('stream')}
            className={`px-3 py-1.5 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
              activeTab === 'stream'
                ? 'bg-white text-slate-900 shadow-xs'
                : 'text-slate-600 hover:text-slate-900'
            }`}
          >
            Durable Stream Initializer
          </button>
        </div>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-12 gap-6 items-start">
        {/* Left Form Column */}
        <div className="lg:col-span-5 rounded-lg border border-slate-200 bg-white p-5 space-y-4">
          {activeTab === 'handler' ? (
            <>
              <div>
                <label htmlFor="h-class" className="block text-xs font-medium text-slate-700 mb-1">
                  Handler Class Name
                </label>
                <input
                  id="h-class"
                  type="text"
                  value={handlerState.className}
                  onChange={(e) => setHandlerState((s) => ({ ...s, className: e.target.value }))}
                  className="w-full rounded-md border border-slate-200 px-3 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                />
              </div>

              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label htmlFor="h-prefix" className="block text-xs font-medium text-slate-700 mb-1">
                    Subject Prefix
                  </label>
                  <input
                    id="h-prefix"
                    type="text"
                    value={handlerState.prefixValue}
                    onChange={(e) => setHandlerState((s) => ({ ...s, prefixValue: e.target.value }))}
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
                <div>
                  <label htmlFor="h-suffix" className="block text-xs font-medium text-slate-700 mb-1">
                    Subject Suffix
                  </label>
                  <input
                    id="h-suffix"
                    type="text"
                    value={handlerState.subjectSuffix}
                    onChange={(e) => setHandlerState((s) => ({ ...s, subjectSuffix: e.target.value }))}
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
              </div>

              <div className="grid grid-cols-2 gap-3">
                <div>
                  <span className="block text-xs font-medium text-slate-700 mb-1.5">Delivery Mode</span>
                  <div className="grid grid-cols-2 gap-1 rounded-lg bg-slate-100 p-1">
                    {([true, false] as const).map((d) => (
                      <button
                        key={String(d)}
                        type="button"
                        onClick={() => setHandlerState((s) => ({ ...s, durable: d }))}
                        className={`py-1 text-xs font-medium rounded-md transition-colors ${
                          handlerState.durable === d
                            ? 'bg-white text-slate-900 shadow-xs'
                            : 'text-slate-600 hover:text-slate-900'
                        }`}
                      >
                        {d ? 'Durable' : 'Core'}
                      </button>
                    ))}
                  </div>
                </div>

                <div>
                  <span className="block text-xs font-medium text-slate-700 mb-1.5">Payload Mode</span>
                  <div className="grid grid-cols-2 gap-1 rounded-lg bg-slate-100 p-1">
                    {([true, false] as const).map((ce) => (
                      <button
                        key={String(ce)}
                        type="button"
                        onClick={() => setHandlerState((s) => ({ ...s, useCloudEvent: ce }))}
                        className={`py-1 text-xs font-medium rounded-md transition-colors ${
                          handlerState.useCloudEvent === ce
                            ? 'bg-white text-slate-900 shadow-xs'
                            : 'text-slate-600 hover:text-slate-900'
                        }`}
                      >
                        {ce ? 'CloudEvent' : 'RawEvent'}
                      </button>
                    ))}
                  </div>
                </div>
              </div>

              <div className="grid grid-cols-3 gap-3">
                <div>
                  <label htmlFor="h-inst" className="block text-xs font-medium text-slate-700 mb-1">
                    Instances
                  </label>
                  <input
                    id="h-inst"
                    type="number"
                    min={1}
                    value={handlerState.numberOfInstances}
                    onChange={(e) =>
                      setHandlerState((s) => ({ ...s, numberOfInstances: Number(e.target.value) }))
                    }
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
                <div>
                  <label htmlFor="h-part" className="block text-xs font-medium text-slate-700 mb-1">
                    Partitions
                  </label>
                  <input
                    id="h-part"
                    type="number"
                    min={1}
                    value={handlerState.numberOfPartitions}
                    onChange={(e) =>
                      setHandlerState((s) => ({ ...s, numberOfPartitions: Number(e.target.value) }))
                    }
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
                <div>
                  <label htmlFor="h-batch" className="block text-xs font-medium text-slate-700 mb-1">
                    Batch Size
                  </label>
                  <input
                    id="h-batch"
                    type="number"
                    min={1}
                    value={handlerState.batchSize}
                    onChange={(e) =>
                      setHandlerState((s) => ({ ...s, batchSize: Number(e.target.value) }))
                    }
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
              </div>

              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label htmlFor="h-delay" className="block text-xs font-medium text-slate-700 mb-1">
                    Consume Delay (ms)
                  </label>
                  <input
                    id="h-delay"
                    type="number"
                    min={0}
                    value={handlerState.consumeDelayMs}
                    onChange={(e) =>
                      setHandlerState((s) => ({ ...s, consumeDelayMs: Number(e.target.value) }))
                    }
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
                <div>
                  <label htmlFor="h-maxdel" className="block text-xs font-medium text-slate-700 mb-1">
                    Max Deliver (DLQ)
                  </label>
                  <input
                    id="h-maxdel"
                    type="number"
                    min={1}
                    value={handlerState.maxDeliver}
                    onChange={(e) =>
                      setHandlerState((s) => ({ ...s, maxDeliver: Number(e.target.value) }))
                    }
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
              </div>

              <label className="flex items-center gap-2 text-xs text-slate-700 cursor-pointer pt-1">
                <input
                  type="checkbox"
                  checked={handlerState.useIdempotencyStore}
                  onChange={(e) =>
                    setHandlerState((s) => ({ ...s, useIdempotencyStore: e.target.checked }))
                  }
                  className="rounded border-slate-300 text-blue-600 focus:ring-blue-600"
                />
                Enable two-phase idempotency store (&ldquo;0&rdquo; → &ldquo;1&rdquo;)
              </label>

              {handlerState.durable ? (
                <div className="border-t border-slate-100 pt-4 space-y-3">
                  <div className="text-xs font-semibold text-slate-900">
                    CvpNatsHandlerConfigCustomizer (JetStream Pull)
                  </div>

                  <div className="grid grid-cols-2 gap-3">
                    <div>
                      <label htmlFor="h-stream" className="block text-xs font-medium text-slate-700 mb-1">
                        Stream Name
                      </label>
                      <input
                        id="h-stream"
                        type="text"
                        value={handlerState.streamName}
                        onChange={(e) => setHandlerState((s) => ({ ...s, streamName: e.target.value }))}
                        className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                      />
                    </div>
                    <div>
                      <label htmlFor="h-durable" className="block text-xs font-medium text-slate-700 mb-1">
                        Durable Name
                      </label>
                      <input
                        id="h-durable"
                        type="text"
                        value={handlerState.durableName}
                        onChange={(e) => setHandlerState((s) => ({ ...s, durableName: e.target.value }))}
                        className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                      />
                    </div>
                  </div>

                  <div className="grid grid-cols-2 gap-3">
                    <div>
                      <label htmlFor="h-policy" className="block text-xs font-medium text-slate-700 mb-1">
                        DeliverPolicy
                      </label>
                      <select
                        id="h-policy"
                        value={handlerState.deliverPolicy}
                        onChange={(e) =>
                          setHandlerState((s) => ({
                            ...s,
                            deliverPolicy: e.target.value as V2HandlerWorkbenchState['deliverPolicy'],
                          }))
                        }
                        className="w-full rounded-md border border-slate-200 bg-white px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                      >
                        <option value="All">All</option>
                        <option value="Last">Last</option>
                        <option value="New">New</option>
                        <option value="LastPerSubject">LastPerSubject</option>
                      </select>
                    </div>
                    <div>
                      <label htmlFor="h-ackwait" className="block text-xs font-medium text-slate-700 mb-1">
                        Ack Wait (s)
                      </label>
                      <input
                        id="h-ackwait"
                        type="number"
                        min={1}
                        value={handlerState.ackWaitSec}
                        onChange={(e) =>
                          setHandlerState((s) => ({ ...s, ackWaitSec: Number(e.target.value) }))
                        }
                        className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                      />
                    </div>
                  </div>

                  <div className="grid grid-cols-3 gap-3">
                    <div>
                      <label htmlFor="h-hb" className="block text-xs font-medium text-slate-700 mb-1">
                        Heartbeat (s)
                      </label>
                      <input
                        id="h-hb"
                        type="number"
                        min={1}
                        value={handlerState.heartbeatIntervalSec}
                        onChange={(e) =>
                          setHandlerState((s) => ({
                            ...s,
                            heartbeatIntervalSec: Number(e.target.value),
                          }))
                        }
                        className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                      />
                    </div>
                    <div>
                      <label htmlFor="h-nak" className="block text-xs font-medium text-slate-700 mb-1">
                        NAK Delay (s)
                      </label>
                      <input
                        id="h-nak"
                        type="number"
                        min={0}
                        value={handlerState.nakDelaySec}
                        onChange={(e) =>
                          setHandlerState((s) => ({ ...s, nakDelaySec: Number(e.target.value) }))
                        }
                        className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                      />
                    </div>
                    <div>
                      <label htmlFor="h-rep" className="block text-xs font-medium text-slate-700 mb-1">
                        Replicas
                      </label>
                      <input
                        id="h-rep"
                        type="number"
                        min={1}
                        max={5}
                        value={handlerState.numReplicas}
                        onChange={(e) =>
                          setHandlerState((s) => ({ ...s, numReplicas: Number(e.target.value) }))
                        }
                        className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                      />
                    </div>
                  </div>

                  <label className="flex items-center gap-2 text-xs text-slate-700 cursor-pointer">
                    <input
                      type="checkbox"
                      checked={handlerState.enableBackOff}
                      onChange={(e) =>
                        setHandlerState((s) => ({ ...s, enableBackOff: e.target.checked }))
                      }
                      className="rounded border-slate-300 text-blue-600 focus:ring-blue-600"
                    />
                    Include stepped redelivery backOff schedule (2s, 10s, 30s)
                  </label>
                </div>
              ) : (
                <div className="border-t border-slate-100 pt-4">
                  <label htmlFor="h-qgroup" className="block text-xs font-medium text-slate-700 mb-1">
                    Core NATS Queue Group Override
                  </label>
                  <input
                    id="h-qgroup"
                    type="text"
                    value={handlerState.queueGroup}
                    onChange={(e) => setHandlerState((s) => ({ ...s, queueGroup: e.target.value }))}
                    className="w-full rounded-md border border-slate-200 px-3 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
              )}
            </>
          ) : (
            <>
              <div>
                <label htmlFor="s-class" className="block text-xs font-medium text-slate-700 mb-1">
                  Initializer Class Name
                </label>
                <input
                  id="s-class"
                  type="text"
                  value={streamState.className}
                  onChange={(e) => setStreamState((s) => ({ ...s, className: e.target.value }))}
                  className="w-full rounded-md border border-slate-200 px-3 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                />
              </div>

              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label htmlFor="s-name" className="block text-xs font-medium text-slate-700 mb-1">
                    Stream Name
                  </label>
                  <input
                    id="s-name"
                    type="text"
                    value={streamState.streamName}
                    onChange={(e) => setStreamState((s) => ({ ...s, streamName: e.target.value }))}
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
                <div>
                  <label htmlFor="s-subj" className="block text-xs font-medium text-slate-700 mb-1">
                    Subjects (comma-sep)
                  </label>
                  <input
                    id="s-subj"
                    type="text"
                    value={streamState.subjectPatterns}
                    onChange={(e) =>
                      setStreamState((s) => ({ ...s, subjectPatterns: e.target.value }))
                    }
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
              </div>

              <div>
                <label htmlFor="s-desc" className="block text-xs font-medium text-slate-700 mb-1">
                  Description
                </label>
                <input
                  id="s-desc"
                  type="text"
                  value={streamState.description}
                  onChange={(e) => setStreamState((s) => ({ ...s, description: e.target.value }))}
                  className="w-full rounded-md border border-slate-200 px-3 py-1.5 text-xs text-slate-900 focus:border-blue-600 focus:outline-none"
                />
              </div>

              <div className="grid grid-cols-3 gap-3">
                <div>
                  <label htmlFor="s-storage" className="block text-xs font-medium text-slate-700 mb-1">
                    Storage
                  </label>
                  <select
                    id="s-storage"
                    value={streamState.storageType}
                    onChange={(e) =>
                      setStreamState((s) => ({
                        ...s,
                        storageType: e.target.value as 'File' | 'Memory',
                      }))
                    }
                    className="w-full rounded-md border border-slate-200 bg-white px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                  >
                    <option value="File">File</option>
                    <option value="Memory">Memory</option>
                  </select>
                </div>
                <div>
                  <label htmlFor="s-ret" className="block text-xs font-medium text-slate-700 mb-1">
                    Retention
                  </label>
                  <select
                    id="s-ret"
                    value={streamState.retentionPolicy}
                    onChange={(e) =>
                      setStreamState((s) => ({
                        ...s,
                        retentionPolicy: e.target.value as 'Limits' | 'Interest' | 'WorkQueue',
                      }))
                    }
                    className="w-full rounded-md border border-slate-200 bg-white px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                  >
                    <option value="Limits">Limits</option>
                    <option value="Interest">Interest</option>
                    <option value="WorkQueue">WorkQueue</option>
                  </select>
                </div>
                <div>
                  <label htmlFor="s-disc" className="block text-xs font-medium text-slate-700 mb-1">
                    Discard
                  </label>
                  <select
                    id="s-disc"
                    value={streamState.discardPolicy}
                    onChange={(e) =>
                      setStreamState((s) => ({
                        ...s,
                        discardPolicy: e.target.value as 'Old' | 'New',
                      }))
                    }
                    className="w-full rounded-md border border-slate-200 bg-white px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                  >
                    <option value="Old">Old</option>
                    <option value="New">New</option>
                  </select>
                </div>
              </div>

              <div className="grid grid-cols-3 gap-3">
                <div>
                  <label htmlFor="s-age" className="block text-xs font-medium text-slate-700 mb-1">
                    Max Age (days)
                  </label>
                  <input
                    id="s-age"
                    type="number"
                    min={1}
                    value={streamState.maxAgeDays}
                    onChange={(e) =>
                      setStreamState((s) => ({ ...s, maxAgeDays: Number(e.target.value) }))
                    }
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
                <div>
                  <label htmlFor="s-bytes" className="block text-xs font-medium text-slate-700 mb-1">
                    Max Size (MB)
                  </label>
                  <input
                    id="s-bytes"
                    type="number"
                    min={1}
                    value={streamState.maxBytesMb}
                    onChange={(e) =>
                      setStreamState((s) => ({ ...s, maxBytesMb: Number(e.target.value) }))
                    }
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
                <div>
                  <label htmlFor="s-rep" className="block text-xs font-medium text-slate-700 mb-1">
                    Replicas
                  </label>
                  <input
                    id="s-rep"
                    type="number"
                    min={1}
                    max={5}
                    value={streamState.replicas}
                    onChange={(e) =>
                      setStreamState((s) => ({ ...s, replicas: Number(e.target.value) }))
                    }
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
              </div>

              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label htmlFor="s-comp" className="block text-xs font-medium text-slate-700 mb-1">
                    Compression
                  </label>
                  <select
                    id="s-comp"
                    value={streamState.compressionOption}
                    onChange={(e) =>
                      setStreamState((s) => ({
                        ...s,
                        compressionOption: e.target.value as 'None' | 'S2',
                      }))
                    }
                    className="w-full rounded-md border border-slate-200 bg-white px-2.5 py-1.5 text-xs font-mono text-slate-900 focus:border-blue-600 focus:outline-none"
                  >
                    <option value="S2">S2</option>
                    <option value="None">None</option>
                  </select>
                </div>
                <div>
                  <label htmlFor="s-dup" className="block text-xs font-medium text-slate-700 mb-1">
                    Dup Window (s)
                  </label>
                  <input
                    id="s-dup"
                    type="number"
                    min={1}
                    value={streamState.duplicateWindowSec}
                    onChange={(e) =>
                      setStreamState((s) => ({
                        ...s,
                        duplicateWindowSec: Number(e.target.value),
                      }))
                    }
                    className="w-full rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-mono tabular-nums text-slate-900 focus:border-blue-600 focus:outline-none"
                  />
                </div>
              </div>

              <div className="grid grid-cols-2 gap-2 pt-1 text-xs text-slate-700">
                <label className="flex items-center gap-2 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={streamState.autoUpdate}
                    onChange={(e) =>
                      setStreamState((s) => ({ ...s, autoUpdate: e.target.checked }))
                    }
                    className="rounded border-slate-300 text-blue-600"
                  />
                  autoUpdate()
                </label>
                <label className="flex items-center gap-2 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={streamState.allowDirect}
                    onChange={(e) =>
                      setStreamState((s) => ({ ...s, allowDirect: e.target.checked }))
                    }
                    className="rounded border-slate-300 text-blue-600"
                  />
                  allowDirect
                </label>
                <label className="flex items-center gap-2 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={streamState.discardNewPerSubject}
                    onChange={(e) =>
                      setStreamState((s) => ({ ...s, discardNewPerSubject: e.target.checked }))
                    }
                    className="rounded border-slate-300 text-blue-600"
                  />
                  discardNewPerSubject
                </label>
                <label className="flex items-center gap-2 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={streamState.denyDelete}
                    onChange={(e) =>
                      setStreamState((s) => ({ ...s, denyDelete: e.target.checked }))
                    }
                    className="rounded border-slate-300 text-blue-600"
                  />
                  denyDelete
                </label>
              </div>
            </>
          )}

          {/* Live Validation Summary */}
          <div className="border-t border-slate-100 pt-3 space-y-2">
            {notices.map((n, idx) => (
              <div
                key={idx}
                className={`flex items-start gap-2 rounded-md border px-3 py-2 text-xs ${
                  n.level === 'error'
                    ? 'border-red-200 bg-red-50 text-red-700'
                    : n.level === 'warning'
                    ? 'border-amber-200 bg-amber-50 text-amber-800'
                    : 'border-emerald-200 bg-emerald-50 text-emerald-800'
                }`}
              >
                {n.level === 'error' ? (
                  <XCircle className="h-3.5 w-3.5 shrink-0 mt-0.5" />
                ) : n.level === 'warning' ? (
                  <AlertTriangle className="h-3.5 w-3.5 shrink-0 mt-0.5" />
                ) : (
                  <CheckCircle2 className="h-3.5 w-3.5 shrink-0 mt-0.5" />
                )}
                <span>{n.message}</span>
              </div>
            ))}
          </div>
        </div>

        {/* Right Code Output Column */}
        <div className="lg:col-span-7 rounded-lg border border-slate-200 bg-white overflow-hidden">
          <div className="flex items-center justify-between gap-4 border-b border-slate-200 bg-slate-50 px-4 py-2.5">
            <span className="text-xs font-mono text-slate-700 truncate">{fileHeaderName}</span>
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
              {copied ? 'Copied' : 'Copy Java'}
            </button>
          </div>
          <div className="p-4 overflow-x-auto">
            <pre className="text-xs leading-relaxed font-mono text-slate-800 whitespace-pre">
              {generatedCode}
            </pre>
          </div>
        </div>
      </div>
    </div>
  );
}
