import { useEffect, useMemo, useRef, useState } from 'react';
import mermaid from 'mermaid';
import { Check, Copy, FileText, LayoutGrid, RefreshCw, RotateCcw, Search, ZoomIn, ZoomOut } from 'lucide-react';
import { ensureMermaidInitialized } from '../lib/mermaidConfig';
import type { ArchitectureDocResponse, EventBusVersion } from '../types';

ensureMermaidInitialized();

interface ArchitectureViewProps {
  version: EventBusVersion;
  onVersionChange: (version: EventBusVersion) => void;
}

function renderInlineCode(text: string) {
  const boldParts = text.split(/(\*\*[\s\S]+?\*\*)/g);
  return boldParts.map((bp, bIdx) => {
    const isBold = bp.startsWith('**') && bp.endsWith('**') && bp.length > 4;
    const inner = isBold ? bp.slice(2, -2) : bp;
    const codeParts = inner.split(/(`[^`]+`)/g).map((part, idx) => {
      if (part.startsWith('`') && part.endsWith('`')) {
        return (
          <code
            key={`${bIdx}-${idx}`}
            className="rounded bg-slate-100 px-1 py-0.5 text-[11px] font-mono text-slate-900"
          >
            {part.slice(1, -1)}
          </code>
        );
      }
      return <span key={`${bIdx}-${idx}`}>{part}</span>;
    });
    return isBold ? (
      <strong key={bIdx} className="font-semibold text-slate-900">
        {codeParts}
      </strong>
    ) : (
      <span key={bIdx}>{codeParts}</span>
    );
  });
}

export function ArchitectureView({ version, onVersionChange }: ArchitectureViewProps) {
  const [doc, setDoc] = useState<ArchitectureDocResponse | null>(null);
  const [loading, setLoading] = useState<boolean>(true);
  const [error, setError] = useState<string | null>(null);
  const [viewMode, setViewMode] = useState<'structured' | 'markdown'>('structured');
  const [categoryFilter, setCategoryFilter] = useState<string>('All');
  const [adrSearch, setAdrSearch] = useState<string>('');
  const [zoom, setZoom] = useState<number>(100);
  const [renderedSvg, setRenderedSvg] = useState<string>('');
  const [renderError, setRenderError] = useState<string | null>(null);
  const [copied, setCopied] = useState<boolean>(false);
  const renderCounterRef = useRef<number>(0);

  const loadArchitecture = async (targetVersion: EventBusVersion) => {
    setLoading(true);
    setError(null);
    try {
      const res = await fetch(`/api/workspace/architecture?version=${targetVersion}`);
      if (!res.ok) {
        throw new Error(`Architecture API returned HTTP ${res.status}`);
      }
      const data = (await res.json()) as ArchitectureDocResponse;
      setDoc(data);
      setCategoryFilter('All');
      setAdrSearch('');
      setZoom(100);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load architecture documentation');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void loadArchitecture(version);
  }, [version]);

  useEffect(() => {
    if (!doc || !doc.mermaid || viewMode !== 'structured') {
      return;
    }
    let cancelled = false;
    setRenderError(null);
    renderCounterRef.current += 1;
    const diagramId = `cvp-arch-${version}-${renderCounterRef.current}`;

    mermaid
      .render(diagramId, doc.mermaid)
      .then(({ svg }) => {
        if (!cancelled) {
          setRenderedSvg(svg);
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setRenderError(err instanceof Error ? err.message : 'Failed to render architecture diagram');
          setRenderedSvg('');
        }
      });

    return () => {
      cancelled = true;
    };
  }, [doc, version, viewMode]);

  const categories = useMemo(() => {
    if (!doc) return ['All'];
    const unique = Array.from(new Set(doc.decisions.map((d) => d.category)));
    return ['All', ...unique];
  }, [doc]);

  const filteredDecisions = useMemo(() => {
    if (!doc) return [];
    const q = adrSearch.trim().toLowerCase();
    return doc.decisions.filter((d) => {
      const matchesCat = categoryFilter === 'All' || d.category === categoryFilter;
      const matchesSearch =
        q.length === 0 ||
        d.id.toLowerCase().includes(q) ||
        d.title.toLowerCase().includes(q) ||
        d.chosenApproach.toLowerCase().includes(q) ||
        d.why.toLowerCase().includes(q) ||
        d.alternativesConsidered.toLowerCase().includes(q);
      return matchesCat && matchesSearch;
    });
  }, [doc, categoryFilter, adrSearch]);

  const handleCopyMarkdown = async () => {
    if (!doc) return;
    await navigator.clipboard.writeText(doc.rawMarkdown);
    setCopied(true);
    window.setTimeout(() => setCopied(false), 1800);
  };

  if (loading && !doc) {
    return (
      <div className="space-y-6">
        <div className="h-24 rounded-lg border border-slate-200 bg-white animate-pulse" />
        <div className="h-[420px] rounded-lg border border-slate-200 bg-white animate-pulse" />
      </div>
    );
  }

  if (error) {
    return (
      <div className="rounded-lg border border-red-200 bg-white p-6">
        <h2 className="text-base font-semibold text-slate-900">Architecture documentation unavailable</h2>
        <p className="mt-1 text-sm text-slate-600">{error}</p>
        <button
          type="button"
          onClick={() => void loadArchitecture(version)}
          className="mt-4 inline-flex items-center gap-2 rounded-md bg-blue-600 px-4 py-2 text-sm font-medium text-white hover:bg-blue-700 transition-colors"
        >
          <RefreshCw className="h-4 w-4" />
          Retry
        </button>
      </div>
    );
  }

  if (!doc) {
    return null;
  }

  return (
    <div className="space-y-8">
      {/* Header & Controls */}
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="max-w-3xl">
          <div className="flex items-center gap-2 text-xs font-mono text-slate-500 mb-1">
            <span>{doc.sourcePath}</span>
            <span>·</span>
            <span>{doc.decisions.length} ADRs</span>
          </div>
          <h2 className="text-lg font-semibold text-slate-900">{doc.title}</h2>
          <p className="mt-1 text-sm text-slate-600 leading-relaxed">{renderInlineCode(doc.summary)}</p>
        </div>

        <div className="flex flex-wrap items-center gap-2 shrink-0">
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

          <div className="inline-flex items-center gap-1 rounded-lg bg-slate-100 p-1">
            <button
              type="button"
              onClick={() => setViewMode('structured')}
              className={`inline-flex items-center gap-1.5 px-2.5 py-1 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
                viewMode === 'structured'
                  ? 'bg-white text-slate-900 shadow-xs'
                  : 'text-slate-600 hover:text-slate-900'
              }`}
            >
              <LayoutGrid className="h-3.5 w-3.5" />
              Structured
            </button>
            <button
              type="button"
              onClick={() => setViewMode('markdown')}
              className={`inline-flex items-center gap-1.5 px-2.5 py-1 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
                viewMode === 'markdown'
                  ? 'bg-white text-slate-900 shadow-xs'
                  : 'text-slate-600 hover:text-slate-900'
              }`}
            >
              <FileText className="h-3.5 w-3.5" />
              Markdown
            </button>
          </div>

          <button
            type="button"
            onClick={handleCopyMarkdown}
            className="inline-flex items-center gap-1.5 rounded-md border border-slate-200 bg-white px-2.5 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-100 transition-colors whitespace-nowrap"
          >
            {copied ? <Check className="h-3.5 w-3.5 text-emerald-600" /> : <Copy className="h-3.5 w-3.5" />}
            {copied ? 'Copied' : 'Copy Doc'}
          </button>
        </div>
      </div>

      {viewMode === 'markdown' ? (
        <div className="rounded-lg border border-slate-200 bg-white overflow-hidden">
          <div className="border-b border-slate-200 bg-slate-50 px-4 py-2.5 text-xs font-mono text-slate-600">
            {doc.sourcePath}
          </div>
          <div className="p-5 overflow-x-auto">
            <pre className="text-xs leading-relaxed font-mono text-slate-800 whitespace-pre-wrap">
              {doc.rawMarkdown}
            </pre>
          </div>
        </div>
      ) : (
        <>
          {/* Broker Tech Stack Support */}
          {doc.brokerSupportTable && (
            <section aria-labelledby="broker-support-heading" className="rounded-lg border border-slate-200 bg-white overflow-hidden">
              <div
                id="broker-support-heading"
                className="border-b border-slate-200 bg-slate-50 px-5 py-2.5 text-xs font-semibold text-slate-800"
              >
                {doc.brokerSupportTable.title}
              </div>
              <div className="overflow-x-auto">
                <table className="w-full text-left border-collapse">
                  <thead>
                    <tr className="border-b border-slate-200 text-xs font-medium text-slate-500">
                      {doc.brokerSupportTable.headers.map((header) => (
                        <th key={header} className="py-2.5 px-5 whitespace-nowrap">
                          {renderInlineCode(header)}
                        </th>
                      ))}
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100 text-xs">
                    {doc.brokerSupportTable.rows.map((row, rowIdx) => (
                      <tr key={rowIdx} className="hover:bg-slate-50 transition-colors align-top">
                        {row.map((cell, cellIdx) => (
                          <td
                            key={cellIdx}
                            className={`py-2.5 px-5 leading-relaxed ${
                              cellIdx === 0
                                ? 'font-medium text-slate-900 whitespace-nowrap'
                                : cellIdx === 1
                                  ? 'text-slate-700 whitespace-nowrap'
                                  : 'text-slate-600'
                            }`}
                          >
                            {renderInlineCode(cell)}
                          </td>
                        ))}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>
          )}

          {/* System Architecture Blueprint */}
          <section aria-labelledby="arch-blueprint-heading" className="space-y-4">
            <div className="rounded-lg border border-slate-200 bg-white overflow-hidden">
              <div className="flex flex-wrap items-center justify-between gap-4 border-b border-slate-200 bg-slate-50 px-5 py-3">
                <div>
                  <h3 id="arch-blueprint-heading" className="text-sm font-semibold text-slate-900">
                    System Architecture Blueprint
                  </h3>
                  <p className="text-xs text-slate-600">
                    End-to-end component topology rendered live from <code className="font-mono">{doc.sourcePath}</code>.
                  </p>
                </div>

                <div className="flex items-center gap-2 shrink-0">
                  <div className="inline-flex items-center rounded-md border border-slate-200 bg-white">
                    <button
                      type="button"
                      onClick={() => setZoom((z) => Math.max(60, z - 15))}
                      aria-label="Zoom out architecture diagram"
                      className="p-1.5 text-slate-600 hover:text-slate-900 hover:bg-slate-50 transition-colors"
                    >
                      <ZoomOut className="h-3.5 w-3.5" />
                    </button>
                    <span className="px-2 text-xs font-mono tabular-nums text-slate-700 border-x border-slate-200">
                      {zoom}%
                    </span>
                    <button
                      type="button"
                      onClick={() => setZoom((z) => Math.min(180, z + 15))}
                      aria-label="Zoom in architecture diagram"
                      className="p-1.5 text-slate-600 hover:text-slate-900 hover:bg-slate-50 transition-colors"
                    >
                      <ZoomIn className="h-3.5 w-3.5" />
                    </button>
                    <button
                      type="button"
                      onClick={() => setZoom(100)}
                      aria-label="Reset architecture zoom"
                      className="p-1.5 text-slate-600 hover:text-slate-900 hover:bg-slate-50 border-l border-slate-200 transition-colors"
                    >
                      <RotateCcw className="h-3.5 w-3.5" />
                    </button>
                  </div>
                </div>
              </div>

              <div className="overflow-auto bg-white p-6 min-h-[360px]">
                {renderError ? (
                  <div className="rounded-md border border-red-200 bg-red-50 p-4 text-xs text-red-700">
                    {renderError}
                  </div>
                ) : renderedSvg ? (
                  <div
                    className="mx-auto [&>svg]:w-full [&>svg]:h-auto [&>svg]:mx-auto transition-[width] duration-150"
                    style={{ width: `${zoom}%`, minWidth: zoom > 100 ? `${zoom}%` : undefined, maxWidth: zoom <= 100 ? '960px' : 'none' }}
                    dangerouslySetInnerHTML={{ __html: renderedSvg }}
                  />
                ) : (
                  <div className="h-64 animate-pulse rounded bg-slate-50" />
                )}
              </div>
            </div>

            {doc.layers.length > 0 && (
              <div className="rounded-lg border border-slate-200 bg-white overflow-hidden">
                <div className="border-b border-slate-200 bg-slate-50 px-5 py-2.5 text-xs font-semibold text-slate-700">
                  Layered Component Responsibilities
                </div>
                <div className="overflow-x-auto">
                  <table className="w-full text-left border-collapse">
                    <thead>
                      <tr className="border-b border-slate-200 bg-white text-xs font-medium text-slate-500">
                        <th className="py-2.5 px-5 whitespace-nowrap">Layer</th>
                        <th className="py-2.5 px-5">Core Types</th>
                        <th className="py-2.5 px-5">Responsibility</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-100 text-xs">
                      {doc.layers.map((layer) => (
                        <tr key={layer.layer} className="hover:bg-slate-50 transition-colors align-top">
                          <td className="py-2.5 px-5 font-semibold text-slate-900 whitespace-nowrap">
                            {layer.layer}
                          </td>
                          <td className="py-2.5 px-5 font-mono text-blue-700 leading-relaxed">
                            {layer.classes}
                          </td>
                          <td className="py-2.5 px-5 text-slate-600 leading-relaxed">
                            {renderInlineCode(layer.responsibility)}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
          </section>

          {/* Data & Reliability Strategy */}
          {doc.dataStrategyTables.length > 0 && (
            <section aria-labelledby="data-strategy-heading" className="space-y-4">
              <div>
                <h3 id="data-strategy-heading" className="text-base font-semibold text-slate-900">
                  Data &amp; Reliability Strategy
                </h3>
                <p className="text-sm text-slate-600">
                  State transitions, batch acknowledgment contracts, and customizer precedence invariants enforced by the runtime.
                </p>
              </div>

              <div className="space-y-4">
                {doc.dataStrategyTables.map((table) => (
                  <div
                    key={table.title}
                    className="rounded-lg border border-slate-200 bg-white overflow-hidden"
                  >
                    <div className="border-b border-slate-200 bg-slate-50 px-5 py-2.5 text-xs font-semibold text-slate-800">
                      {table.title}
                    </div>
                    <div className="overflow-x-auto">
                      <table className="w-full text-left border-collapse">
                        <thead>
                          <tr className="border-b border-slate-200 text-xs font-medium text-slate-500">
                            {table.headers.map((header) => (
                              <th key={header} className="py-2.5 px-5 whitespace-nowrap">
                                {renderInlineCode(header)}
                              </th>
                            ))}
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-slate-100 text-xs">
                          {table.rows.map((row, rowIdx) => (
                            <tr key={rowIdx} className="hover:bg-slate-50 transition-colors align-top">
                              {row.map((cell, cellIdx) => (
                                <td
                                  key={cellIdx}
                                  className={`py-2.5 px-5 leading-relaxed ${
                                    cellIdx === 0
                                      ? 'font-medium text-slate-900 whitespace-nowrap'
                                      : 'text-slate-600'
                                  }`}
                                >
                                  {renderInlineCode(cell)}
                                </td>
                              ))}
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  </div>
                ))}
              </div>
            </section>
          )}

          {/* Key Architectural Decisions & Trade-Offs (ADRs) */}
          <section aria-labelledby="adr-heading" className="space-y-4">
            <div className="flex flex-wrap items-end justify-between gap-4">
              <div>
                <h3 id="adr-heading" className="text-base font-semibold text-slate-900">
                  Key Architectural Decisions &amp; Trade-Offs
                </h3>
                <p className="text-sm text-slate-600">
                  Permanent design rationale explaining why each contract, boundary, and reliability choice was selected.
                </p>
              </div>

              <div className="flex flex-wrap items-center gap-2">
                <div className="inline-flex flex-wrap items-center gap-1 rounded-lg bg-slate-100 p-1">
                  {categories.map((cat) => (
                    <button
                      key={cat}
                      type="button"
                      onClick={() => setCategoryFilter(cat)}
                      className={`px-2.5 py-1 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
                        categoryFilter === cat
                          ? 'bg-white text-slate-900 shadow-xs'
                          : 'text-slate-600 hover:text-slate-900'
                      }`}
                    >
                      {cat}
                    </button>
                  ))}
                </div>

                <div className="relative">
                  <Search className="pointer-events-none absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-slate-400" />
                  <input
                    type="text"
                    value={adrSearch}
                    onChange={(e) => setAdrSearch(e.target.value)}
                    placeholder="Filter decisions..."
                    aria-label="Filter architectural decisions"
                    className="w-48 rounded-md border border-slate-200 bg-white py-1.5 pl-8 pr-3 text-xs text-slate-900 placeholder:text-slate-400 focus:border-blue-600 focus:outline-none"
                  />
                </div>
              </div>
            </div>

            {filteredDecisions.length === 0 ? (
              <div className="rounded-lg border border-slate-200 bg-white p-6 text-sm text-slate-600">
                No architectural decisions match your current filter.
              </div>
            ) : (
              <div className="space-y-4">
                {filteredDecisions.map((adr) => (
                  <article
                    key={adr.id}
                    className="rounded-lg border border-slate-200 bg-white overflow-hidden"
                  >
                    <div className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-200 bg-slate-50 px-5 py-3">
                      <div className="flex items-baseline gap-2.5">
                        <span className="font-mono text-xs font-semibold text-blue-700">
                          {adr.id}
                        </span>
                        <h4 className="text-sm font-semibold text-slate-900">{adr.title}</h4>
                      </div>
                      <span className="text-xs font-mono text-slate-500 whitespace-nowrap">
                        {adr.category} · {adr.status}
                      </span>
                    </div>

                    <div className="grid grid-cols-1 lg:grid-cols-3 divide-y lg:divide-y-0 lg:divide-x divide-slate-100 text-xs">
                      <div className="p-4">
                        <div className="font-semibold text-slate-900 mb-1.5">Chosen Approach</div>
                        <p className="text-slate-600 leading-relaxed">
                          {renderInlineCode(adr.chosenApproach)}
                        </p>
                      </div>
                      <div className="p-4">
                        <div className="font-semibold text-slate-900 mb-1.5">Why This Approach</div>
                        <p className="text-slate-600 leading-relaxed">
                          {renderInlineCode(adr.why)}
                        </p>
                      </div>
                      <div className="p-4">
                        <div className="font-semibold text-slate-900 mb-1.5">
                          Alternatives Considered
                        </div>
                        <p className="text-slate-600 leading-relaxed">
                          {renderInlineCode(adr.alternativesConsidered)}
                        </p>
                      </div>
                    </div>
                  </article>
                ))}
              </div>
            )}
          </section>
        </>
      )}
    </div>
  );
}
