import { useEffect, useRef, useState } from 'react';
import mermaid from 'mermaid';
import { Check, Copy, RefreshCw, RotateCcw, ZoomIn, ZoomOut } from 'lucide-react';
import { ensureMermaidInitialized } from '../lib/mermaidConfig';
import type { EventBusVersion, SequenceDiagramDoc } from '../types';

ensureMermaidInitialized();

function renderInlineCode(text: string) {
  return text.split(/(`[^`]+`)/g).map((part, idx) =>
    part.startsWith('`') && part.endsWith('`') ? (
      <code
        key={idx}
        className="rounded bg-slate-100 px-1 py-0.5 text-[11px] font-mono text-slate-900"
      >
        {part.slice(1, -1)}
      </code>
    ) : (
      <span key={idx}>{part}</span>
    )
  );
}

const SHORT_LABELS_V2: Record<string, string> = {
  '01': 'Startup, Streams & Customizers',
  '02': 'Outbound Publish & Partitions',
  '03': 'Durable Batch, Idempotency & DLQ',
  '04': 'Self-Healing Consumer Regen',
  '05': 'Core Micro-Batch & Shutdown',
};

const SHORT_LABELS_V1: Record<string, string> = {
  '01': 'Startup & Provisioning',
  '02': 'Outbound Publish',
  '03': 'Durable Consume & Ack',
  '04': 'Retry, Poison Pill & DLQ',
  '05': 'Core Fire-and-Forget',
  '06': 'Graceful Shutdown',
};

interface SequenceFlowsViewProps {
  version: EventBusVersion;
  onVersionChange: (version: EventBusVersion) => void;
}

export function SequenceFlowsView({ version, onVersionChange }: SequenceFlowsViewProps) {
  const [diagrams, setDiagrams] = useState<SequenceDiagramDoc[]>([]);
  const [selectedId, setSelectedId] = useState<string>('');
  const [loading, setLoading] = useState<boolean>(true);
  const [error, setError] = useState<string | null>(null);
  const [renderedSvg, setRenderedSvg] = useState<string>('');
  const [renderError, setRenderError] = useState<string | null>(null);
  const [zoom, setZoom] = useState<number>(100);
  const [copied, setCopied] = useState<boolean>(false);
  const renderCounterRef = useRef<number>(0);

  const loadDiagrams = async (targetVersion: EventBusVersion) => {
    setLoading(true);
    setError(null);
    try {
      const res = await fetch(`/api/workspace/diagrams?version=${targetVersion}`);
      if (!res.ok) {
        throw new Error(`Diagrams API returned HTTP ${res.status}`);
      }
      const data = (await res.json()) as { diagrams: SequenceDiagramDoc[] };
      setDiagrams(data.diagrams);
      if (data.diagrams.length > 0) {
        setSelectedId(data.diagrams[0].id);
      } else {
        setSelectedId('');
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load sequence diagrams');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void loadDiagrams(version);
  }, [version]);

  const activeDiagram = diagrams.find((d) => d.id === selectedId) ?? diagrams[0] ?? null;

  useEffect(() => {
    if (!activeDiagram) {
      setRenderedSvg('');
      return;
    }

    let cancelled = false;
    setRenderError(null);
    setZoom(100);

    renderCounterRef.current += 1;
    const uniqueId = `cvp-seq-${version}-${activeDiagram.number}-${renderCounterRef.current}`;

    mermaid
      .render(uniqueId, activeDiagram.mermaid)
      .then(({ svg }) => {
        if (!cancelled) {
          setRenderedSvg(svg);
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setRenderError(err instanceof Error ? err.message : 'Failed to render Mermaid diagram');
          setRenderedSvg('');
        }
      });

    return () => {
      cancelled = true;
    };
  }, [activeDiagram, version]);

  const handleCopyMermaid = async () => {
    if (!activeDiagram) return;
    await navigator.clipboard.writeText(activeDiagram.mermaid);
    setCopied(true);
    window.setTimeout(() => setCopied(false), 1800);
  };

  const shortLabels = version === 'v2' ? SHORT_LABELS_V2 : SHORT_LABELS_V1;
  const docsPath =
    version === 'v2'
      ? 'cvp-eventbus-v2/docs/sequence-flows/'
      : 'cvp-eventbus/docs/sequence-flows/';

  if (loading && diagrams.length === 0) {
    return (
      <div className="space-y-6">
        <div className="h-12 rounded-lg border border-slate-200 bg-white animate-pulse" />
        <div className="h-[480px] rounded-lg border border-slate-200 bg-white animate-pulse" />
      </div>
    );
  }

  if (error) {
    return (
      <div className="rounded-lg border border-red-200 bg-white p-6">
        <h2 className="text-base font-semibold text-slate-900">Sequence diagrams unavailable</h2>
        <p className="mt-1 text-sm text-slate-600">{error}</p>
        <button
          type="button"
          onClick={() => void loadDiagrams(version)}
          className="mt-4 inline-flex items-center gap-2 rounded-md bg-blue-600 px-4 py-2 text-sm font-medium text-white hover:bg-blue-700 transition-colors"
        >
          <RefreshCw className="h-4 w-4" />
          Retry
        </button>
      </div>
    );
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <h2 className="text-lg font-semibold text-slate-900">
            End-to-End Sequence Flows ({version.toUpperCase()})
          </h2>
          <p className="text-sm text-slate-600">
            Interactive Mermaid diagrams parsed directly from{' '}
            <code className="text-xs text-slate-800">{docsPath}</code> showing how layers collaborate at runtime.
          </p>
        </div>

        <div className="flex items-center gap-3">
          <div className="inline-flex items-center gap-1 rounded-lg bg-slate-100 p-1">
            {(['v2', 'v1'] as const).map((v) => (
              <button
                key={v}
                type="button"
                onClick={() => onVersionChange(v)}
                className={`px-3 py-1 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
                  version === v
                    ? 'bg-white text-slate-900 shadow-xs'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                {v === 'v2' ? 'EventBus v2' : 'EventBus v1'}
              </button>
            ))}
          </div>
          <span className="text-xs text-slate-500 font-mono tabular-nums whitespace-nowrap">
            {diagrams.length} flows
          </span>
        </div>
      </div>

      {/* Flow Selector Strip */}
      <div className="flex flex-wrap items-center gap-1.5 rounded-lg border border-slate-200 bg-white p-1.5">
        {diagrams.map((diagram) => {
          const isActive = activeDiagram?.id === diagram.id;
          return (
            <button
              key={diagram.id}
              type="button"
              onClick={() => setSelectedId(diagram.id)}
              className={`px-3 py-1.5 rounded-md text-xs font-medium transition-colors whitespace-nowrap ${
                isActive
                  ? 'bg-blue-600 text-white'
                  : 'text-slate-600 hover:bg-slate-100 hover:text-slate-900'
              }`}
            >
              <span className="font-mono tabular-nums mr-1.5 opacity-80">{diagram.number}</span>
              {shortLabels[diagram.number] ?? diagram.title}
            </button>
          );
        })}
      </div>

      {activeDiagram && (
        <div className="space-y-6">
          {/* Diagram Card */}
          <div className="rounded-lg border border-slate-200 bg-white overflow-hidden">
            <div className="flex flex-wrap items-center justify-between gap-4 border-b border-slate-200 bg-slate-50 px-5 py-3">
              <div className="min-w-0">
                <h3 className="text-sm font-semibold text-slate-900">
                  {activeDiagram.number}. {activeDiagram.title}
                </h3>
                <p className="mt-0.5 text-xs text-slate-600 leading-relaxed">
                  {renderInlineCode(activeDiagram.summary)}
                </p>
              </div>

              <div className="flex items-center gap-2 shrink-0">
                <div className="inline-flex items-center rounded-md border border-slate-200 bg-white">
                  <button
                    type="button"
                    onClick={() => setZoom((z) => Math.max(50, z - 15))}
                    aria-label="Zoom out"
                    className="p-1.5 text-slate-600 hover:text-slate-900 hover:bg-slate-50 transition-colors"
                  >
                    <ZoomOut className="h-3.5 w-3.5" />
                  </button>
                  <span className="px-2 text-xs font-mono tabular-nums text-slate-700 border-x border-slate-200">
                    {zoom}%
                  </span>
                  <button
                    type="button"
                    onClick={() => setZoom((z) => Math.min(200, z + 15))}
                    aria-label="Zoom in"
                    className="p-1.5 text-slate-600 hover:text-slate-900 hover:bg-slate-50 transition-colors"
                  >
                    <ZoomIn className="h-3.5 w-3.5" />
                  </button>
                  <button
                    type="button"
                    onClick={() => setZoom(100)}
                    aria-label="Reset zoom"
                    className="p-1.5 text-slate-600 hover:text-slate-900 hover:bg-slate-50 border-l border-slate-200 transition-colors"
                  >
                    <RotateCcw className="h-3.5 w-3.5" />
                  </button>
                </div>

                <button
                  type="button"
                  onClick={handleCopyMermaid}
                  className="inline-flex items-center gap-1.5 rounded-md border border-slate-200 bg-white px-2.5 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-100 transition-colors whitespace-nowrap"
                >
                  {copied ? (
                    <Check className="h-3.5 w-3.5 text-emerald-600" />
                  ) : (
                    <Copy className="h-3.5 w-3.5" />
                  )}
                  {copied ? 'Copied' : 'Copy Mermaid'}
                </button>
              </div>
            </div>

            <div className="overflow-auto bg-white p-6 min-h-[380px] max-h-[720px]">
              {renderError ? (
                <div className="rounded-md border border-red-200 bg-red-50 p-4 text-xs text-red-700">
                  {renderError}
                </div>
              ) : renderedSvg ? (
                <div
                  className="mx-auto [&>svg]:w-full [&>svg]:h-auto [&>svg]:mx-auto transition-[width] duration-150"
                  style={{ width: `${zoom}%`, minWidth: zoom > 100 ? `${zoom}%` : undefined }}
                  dangerouslySetInnerHTML={{ __html: renderedSvg }}
                />
              ) : (
                <div className="h-72 animate-pulse rounded bg-slate-50" />
              )}
            </div>

            <div className="border-t border-slate-200 bg-slate-50 px-5 py-2 flex items-center justify-between text-[11px] font-mono text-slate-500">
              <span>Source: {activeDiagram.sourcePath}</span>
              <span>Scroll horizontally or use zoom controls for wide sequences</span>
            </div>
          </div>

          {/* Participating Layers & Classes Table */}
          {activeDiagram.layers.length > 0 && (
            <div className="rounded-lg border border-slate-200 bg-white overflow-hidden">
              <div className="border-b border-slate-200 bg-slate-50 px-5 py-2.5 text-xs font-semibold text-slate-700">
                Participating Layers &amp; Java Classes
              </div>
              <div className="overflow-x-auto">
                <table className="w-full text-left border-collapse">
                  <thead>
                    <tr className="border-b border-slate-200 bg-white text-xs font-medium text-slate-500">
                      <th className="py-2.5 px-5 whitespace-nowrap">Layer</th>
                      <th className="py-2.5 px-5">Java Classes</th>
                      <th className="py-2.5 px-5">Key Responsibility</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100 text-xs">
                    {activeDiagram.layers.map((item) => (
                      <tr key={item.layer} className="hover:bg-slate-50 transition-colors align-top">
                        <td className="py-2.5 px-5 font-semibold text-slate-900 whitespace-nowrap">
                          {item.layer}
                        </td>
                        <td className="py-2.5 px-5 font-mono text-blue-700 leading-relaxed">
                          {item.classes}
                        </td>
                        <td className="py-2.5 px-5 text-slate-600 leading-relaxed">
                          {item.responsibility}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
