import { useCallback, useEffect, useMemo, useState } from 'react';
import {
  Check,
  Copy,
  Download,
  FileText,
  RotateCcw,
  Search,
  X,
} from 'lucide-react';
import {
  COMPARISON_CATEGORIES,
  DECISION_FACTORS,
  MIGRATION_STEPS,
  SIDE_BY_SIDE_SNIPPETS,
  filterComparisonRows,
  recommendVersion,
  type ComparisonCategory,
} from '../lib/versionComparisonData';
import type { ActiveView, ComparisonDocResponse } from '../types';

interface VersionComparisonViewProps {
  onNavigateView?: (view: ActiveView) => void;
}

type SectionTab = 'matrix' | 'code' | 'migration';

export function VersionComparisonView({ onNavigateView }: VersionComparisonViewProps) {
  const [selectedFactors, setSelectedFactors] = useState<string[]>([]);
  const [activeTab, setActiveTab] = useState<SectionTab>('matrix');
  const [category, setCategory] = useState<ComparisonCategory>('all');
  const [searchQuery, setSearchQuery] = useState('');
  const [copiedId, setCopiedId] = useState<string | null>(null);
  const [docModalOpen, setDocModalOpen] = useState(false);
  const [docData, setDocData] = useState<ComparisonDocResponse | null>(null);
  const [docLoading, setDocLoading] = useState(false);
  const [docError, setDocError] = useState<string | null>(null);

  const recommendation = useMemo(
    () => recommendVersion(selectedFactors),
    [selectedFactors]
  );

  const filteredRows = useMemo(
    () => filterComparisonRows(category, searchQuery),
    [category, searchQuery]
  );

  const loadFullDoc = useCallback(async () => {
    setDocLoading(true);
    setDocError(null);
    try {
      const res = await fetch('/api/workspace/comparison');
      if (!res.ok) {
        throw new Error(`Comparison report API returned HTTP ${res.status}`);
      }
      const data = (await res.json()) as ComparisonDocResponse;
      setDocData(data);
    } catch (err) {
      setDocError(err instanceof Error ? err.message : 'Failed to load comparison report');
    } finally {
      setDocLoading(false);
    }
  }, []);

  useEffect(() => {
    if (docModalOpen && !docData && !docLoading) {
      void loadFullDoc();
    }
  }, [docModalOpen, docData, docLoading, loadFullDoc]);

  const toggleFactor = (id: string) => {
    setSelectedFactors((prev) =>
      prev.includes(id) ? prev.filter((item) => item !== id) : [...prev, id]
    );
  };

  const handleCopy = async (id: string, text: string) => {
    try {
      await navigator.clipboard.writeText(text);
      setCopiedId(id);
      window.setTimeout(() => {
        setCopiedId((current) => (current === id ? null : current));
      }, 1800);
    } catch {
      setCopiedId(null);
    }
  };

  const handleDownloadMarkdown = async () => {
    let markdown = docData?.rawMarkdown ?? null;
    if (!markdown) {
      try {
        const res = await fetch('/api/workspace/comparison');
        if (res.ok) {
          const data = (await res.json()) as ComparisonDocResponse;
          setDocData(data);
          markdown = data.rawMarkdown;
        }
      } catch {
        return;
      }
    }
    if (!markdown) return;
    const blob = new Blob([markdown], { type: 'text/markdown;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = 'V1_VS_V2_COMPARISON.md';
    document.body.appendChild(link);
    link.click();
    link.remove();
    URL.revokeObjectURL(url);
  };

  const recommendationTone =
    recommendation.recommended === 'v2'
      ? 'border-blue-200 bg-blue-50/70'
      : recommendation.recommended === 'v1'
        ? 'border-amber-200 bg-amber-50/70'
        : 'border-slate-300 bg-slate-100/70';

  const recommendationTextTone =
    recommendation.recommended === 'v2'
      ? 'text-blue-900'
      : recommendation.recommended === 'v1'
        ? 'text-amber-900'
        : 'text-slate-900';

  return (
    <div className="space-y-6">
      <div className="flex flex-col sm:flex-row sm:items-end justify-between gap-4">
        <div className="space-y-1.5 min-w-0">
          <div className="flex flex-wrap items-center gap-2 text-xs text-slate-500">
            <span>Extended Reference</span>
            <span aria-hidden="true">·</span>
            <span className="font-mono">cvp-eventbus</span>
            <span aria-hidden="true">vs</span>
            <span className="font-mono">cvp-eventbus-v2</span>
          </div>
          <h1 className="text-2xl font-bold tracking-tight text-slate-900">
            v1 vs v2 Comparison Report
          </h1>
          <p className="text-sm text-slate-600 max-w-3xl">
            Side-by-side breakdown across architecture, handler abstractions, module organization,
            developer UX, reliability guarantees, configuration, and broker support to help you
            choose the right version for your service.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2 shrink-0">
          <button
            type="button"
            onClick={() => setDocModalOpen(true)}
            className="inline-flex items-center gap-1.5 rounded-md border border-slate-200 bg-white px-3 py-2 text-xs font-medium text-slate-700 hover:bg-slate-50 transition-colors whitespace-nowrap"
          >
            <FileText className="h-3.5 w-3.5" />
            <span>Full Report (.md)</span>
          </button>
          <button
            type="button"
            onClick={() => void handleDownloadMarkdown()}
            className="inline-flex items-center gap-1.5 rounded-md bg-slate-900 px-3 py-2 text-xs font-medium text-white hover:bg-slate-800 transition-colors whitespace-nowrap"
          >
            <Download className="h-3.5 w-3.5" />
            <span>Download</span>
          </button>
        </div>
      </div>

      {/* Interactive Decision Helper */}
      <section
        aria-labelledby="decision-helper-heading"
        className="rounded-lg border border-slate-200 bg-white p-5 space-y-4"
      >
        <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-2">
          <div>
            <h2
              id="decision-helper-heading"
              className="text-base font-semibold text-slate-900"
            >
              Quick Version Decision Helper
            </h2>
            <p className="text-xs text-slate-500 mt-0.5">
              Toggle the capabilities your microservice cares about most to compare fit.
            </p>
          </div>
          {selectedFactors.length > 0 && (
            <button
              type="button"
              onClick={() => setSelectedFactors([])}
              className="inline-flex items-center gap-1 text-xs font-medium text-slate-600 hover:text-slate-900 self-start sm:self-auto"
            >
              <RotateCcw className="h-3.5 w-3.5" />
              <span>Reset ({selectedFactors.length})</span>
            </button>
          )}
        </div>

        <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
          {DECISION_FACTORS.map((factor) => {
            const active = selectedFactors.includes(factor.id);
            return (
              <button
                key={factor.id}
                type="button"
                aria-pressed={active}
                onClick={() => toggleFactor(factor.id)}
                className={`text-left rounded-md border p-3 transition-colors flex items-start justify-between gap-3 ${
                  active
                    ? factor.favors === 'v2'
                      ? 'border-blue-500 bg-blue-50/50'
                      : 'border-amber-500 bg-amber-50/50'
                    : 'border-slate-200 bg-white hover:bg-slate-50'
                }`}
              >
                <div className="min-w-0">
                  <div className="text-sm font-medium text-slate-900">{factor.label}</div>
                  <div className="text-xs text-slate-600 mt-0.5">{factor.description}</div>
                </div>
                <div className="shrink-0 text-right">
                  <span className="text-[11px] font-mono text-slate-500">
                    {factor.favors}
                  </span>
                </div>
              </button>
            );
          })}
        </div>

        <div className={`rounded-md border p-4 ${recommendationTone}`}>
          <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-2">
            <div className={`text-sm font-semibold ${recommendationTextTone}`}>
              {recommendation.headline}
            </div>
            <div className="flex items-center gap-2 text-xs font-mono text-slate-600">
              <span>v2 score: {recommendation.v2Score}</span>
              <span aria-hidden="true">·</span>
              <span>v1 score: {recommendation.v1Score}</span>
            </div>
          </div>
          <p className="text-xs text-slate-700 mt-1.5 leading-relaxed">
            {recommendation.rationale}
          </p>
        </div>
      </section>

      {/* Sub-navigation Tabs */}
      <div
        role="tablist"
        aria-label="Comparison report sections"
        className="flex flex-wrap items-center gap-1 rounded-lg bg-slate-100 p-1 w-full sm:w-fit"
      >
        {(
          [
            { id: 'matrix', label: 'Comparison Matrix' },
            { id: 'code', label: 'Side-by-Side Code' },
            { id: 'migration', label: 'Migration Checklist' },
          ] as const
        ).map((tab) => {
          const active = activeTab === tab.id;
          return (
            <button
              key={tab.id}
              type="button"
              role="tab"
              aria-selected={active}
              onClick={() => setActiveTab(tab.id)}
              className={`px-3 py-1.5 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
                active
                  ? 'bg-white text-slate-900 shadow-xs'
                  : 'text-slate-600 hover:text-slate-900'
              }`}
            >
              {tab.label}
            </button>
          );
        })}
      </div>

      {/* Tab 1: Comparison Matrix */}
      {activeTab === 'matrix' && (
        <section className="rounded-lg border border-slate-200 bg-white overflow-hidden">
          <div className="p-4 border-b border-slate-200 space-y-3">
            <div className="flex flex-col md:flex-row md:items-center justify-between gap-3">
              <div className="flex flex-wrap items-center gap-1 rounded-lg bg-slate-100 p-1">
                {COMPARISON_CATEGORIES.map((cat) => {
                  const active = category === cat.id;
                  return (
                    <button
                      key={cat.id}
                      type="button"
                      onClick={() => setCategory(cat.id)}
                      className={`px-2.5 py-1 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
                        active
                          ? 'bg-white text-slate-900 shadow-xs'
                          : 'text-slate-600 hover:text-slate-900'
                      }`}
                    >
                      {cat.label}
                    </button>
                  );
                })}
              </div>

              <div className="relative w-full md:w-64 shrink-0">
                <Search className="h-3.5 w-3.5 text-slate-400 absolute left-3 top-1/2 -translate-y-1/2 pointer-events-none" />
                <input
                  type="search"
                  value={searchQuery}
                  onChange={(e) => setSearchQuery(e.target.value)}
                  placeholder="Filter dimensions or classes..."
                  aria-label="Filter comparison matrix"
                  className="w-full rounded-md border border-slate-200 bg-slate-50 pl-8 pr-3 py-1.5 text-xs text-slate-900 placeholder:text-slate-400 focus:border-blue-500 focus:bg-white focus:outline-none"
                />
              </div>
            </div>

            <div className="text-xs text-slate-500">
              Showing {filteredRows.length} comparison {filteredRows.length === 1 ? 'row' : 'rows'}
              {category !== 'all' && ` in ${COMPARISON_CATEGORIES.find((c) => c.id === category)?.label}`}
              .
            </div>
          </div>

          <div className="overflow-x-auto">
            <table className="w-full min-w-[720px] text-left border-collapse">
              <thead>
                <tr className="border-b border-slate-200 bg-slate-50 text-[11px] font-semibold uppercase tracking-wider text-slate-500">
                  <th className="py-3 px-4 w-48">Dimension</th>
                  <th className="py-3 px-4">cvp-eventbus (v1)</th>
                  <th className="py-3 px-4">cvp-eventbus-v2 (v2)</th>
                  <th className="py-3 px-4 w-28">Edge</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 text-xs align-top">
                {filteredRows.map((row) => (
                  <tr key={row.id} className="hover:bg-slate-50/70 transition-colors">
                    <td className="py-3 px-4">
                      <div className="font-semibold text-slate-900">{row.dimension}</div>
                      <div className="text-[11px] text-slate-500 mt-0.5">{row.note}</div>
                    </td>
                    <td className="py-3 px-4 text-slate-700 leading-relaxed">{row.v1}</td>
                    <td className="py-3 px-4 text-slate-900 leading-relaxed font-medium">
                      {row.v2}
                    </td>
                    <td className="py-3 px-4 font-mono text-[11px] whitespace-nowrap">
                      {row.advantage === 'v2' && (
                        <span className="text-blue-700 font-semibold">v2</span>
                      )}
                      {row.advantage === 'v1' && (
                        <span className="text-amber-700 font-semibold">v1</span>
                      )}
                      {row.advantage === 'equal' && (
                        <span className="text-slate-500">Trade-off</span>
                      )}
                    </td>
                  </tr>
                ))}
                {filteredRows.length === 0 && (
                  <tr>
                    <td colSpan={4} className="py-8 px-4 text-center text-sm text-slate-500">
                      No comparison rows match your current filter.
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </section>
      )}

      {/* Tab 2: Side-by-Side Code */}
      {activeTab === 'code' && (
        <div className="space-y-5">
          {SIDE_BY_SIDE_SNIPPETS.map((snippet) => (
            <section
              key={snippet.id}
              className="rounded-lg border border-slate-200 bg-white overflow-hidden"
            >
              <div className="p-4 border-b border-slate-200">
                <h2 className="text-base font-semibold text-slate-900">{snippet.title}</h2>
                <p className="text-xs text-slate-600 mt-0.5">{snippet.summary}</p>
              </div>
              <div className="grid grid-cols-1 lg:grid-cols-2 divide-y lg:divide-y-0 lg:divide-x divide-slate-200">
                <div className="min-w-0 flex flex-col">
                  <div className="px-4 py-2 bg-slate-50 border-b border-slate-200 flex items-center justify-between gap-2">
                    <span className="text-xs font-mono font-medium text-slate-700 truncate">
                      {snippet.v1Label}
                    </span>
                    <button
                      type="button"
                      onClick={() => void handleCopy(`${snippet.id}-v1`, snippet.v1Code)}
                      aria-label={`Copy ${snippet.v1Label}`}
                      className="inline-flex items-center gap-1 text-[11px] font-medium text-slate-600 hover:text-slate-900 shrink-0"
                    >
                      {copiedId === `${snippet.id}-v1` ? (
                        <>
                          <Check className="h-3.5 w-3.5 text-emerald-600" />
                          <span>Copied</span>
                        </>
                      ) : (
                        <>
                          <Copy className="h-3.5 w-3.5" />
                          <span>Copy</span>
                        </>
                      )}
                    </button>
                  </div>
                  <pre className="p-4 text-xs font-mono text-slate-800 bg-slate-50/40 overflow-x-auto leading-relaxed flex-1">
                    <code>{snippet.v1Code}</code>
                  </pre>
                </div>

                <div className="min-w-0 flex flex-col">
                  <div className="px-4 py-2 bg-blue-50/60 border-b border-slate-200 flex items-center justify-between gap-2">
                    <span className="text-xs font-mono font-medium text-blue-900 truncate">
                      {snippet.v2Label}
                    </span>
                    <button
                      type="button"
                      onClick={() => void handleCopy(`${snippet.id}-v2`, snippet.v2Code)}
                      aria-label={`Copy ${snippet.v2Label}`}
                      className="inline-flex items-center gap-1 text-[11px] font-medium text-blue-700 hover:text-blue-900 shrink-0"
                    >
                      {copiedId === `${snippet.id}-v2` ? (
                        <>
                          <Check className="h-3.5 w-3.5 text-emerald-600" />
                          <span>Copied</span>
                        </>
                      ) : (
                        <>
                          <Copy className="h-3.5 w-3.5" />
                          <span>Copy</span>
                        </>
                      )}
                    </button>
                  </div>
                  <pre className="p-4 text-xs font-mono text-slate-800 bg-white overflow-x-auto leading-relaxed flex-1">
                    <code>{snippet.v2Code}</code>
                  </pre>
                </div>
              </div>
            </section>
          ))}
        </div>
      )}

      {/* Tab 3: Migration Checklist */}
      {activeTab === 'migration' && (
        <section className="rounded-lg border border-slate-200 bg-white p-5 space-y-4">
          <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-2">
            <div>
              <h2 className="text-base font-semibold text-slate-900">
                Migrating from v1 to v2
              </h2>
              <p className="text-xs text-slate-600 mt-0.5">
                Step-by-step upgrade order for an existing Spring Boot microservice.
              </p>
            </div>
            {onNavigateView && (
              <button
                type="button"
                onClick={() => onNavigateView('guide')}
                className="text-xs font-medium text-blue-700 hover:text-blue-900 self-start sm:self-auto whitespace-nowrap"
              >
                Open Integration Guide
              </button>
            )}
          </div>

          <ol className="divide-y divide-slate-100">
            {MIGRATION_STEPS.map((step) => (
              <li key={step.order} className="py-3.5 flex items-start gap-3">
                <span className="text-xs font-mono font-semibold text-blue-700 w-6 shrink-0 pt-0.5">
                  0{step.order}
                </span>
                <div className="min-w-0">
                  <div className="text-sm font-medium text-slate-900">{step.title}</div>
                  <p className="text-xs text-slate-600 mt-0.5 leading-relaxed">{step.detail}</p>
                </div>
              </li>
            ))}
          </ol>

          <div className="rounded-md border border-slate-200 bg-slate-50 p-4 text-xs text-slate-700 leading-relaxed">
            <span className="font-semibold text-slate-900">Broker status note:</span> NATS.io is
            currently the only external broker runtime implemented in both v1 and v2. v1 also ships
            an in-JVM Console adapter and Kafka config/mapper preview classes; v2 reserves{' '}
            <span className="font-mono">CvpBrokerType.KAFKA</span> and{' '}
            <span className="font-mono">CvpBrokerType.RABBITMQ</span> cleanly for future modules.
          </div>
        </section>
      )}

      {/* Full Markdown Modal */}
      {docModalOpen && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="Full comparison report markdown"
          className="fixed inset-0 z-50 flex items-center justify-center bg-slate-900/50 p-4"
        >
          <div className="w-full max-w-4xl max-h-[85vh] rounded-lg border border-slate-200 bg-white flex flex-col overflow-hidden">
            <div className="px-5 py-3.5 border-b border-slate-200 flex items-center justify-between gap-3">
              <div className="min-w-0">
                <div className="text-sm font-semibold text-slate-900 truncate">
                  V1_VS_V2_COMPARISON.md
                </div>
                <div className="text-[11px] font-mono text-slate-500 truncate">
                  {docData?.sourcePath ?? 'cvp-eventbus-v2/docs/V1_VS_V2_COMPARISON.md'}
                </div>
              </div>
              <div className="flex items-center gap-2 shrink-0">
                {docData?.rawMarkdown && (
                  <button
                    type="button"
                    onClick={() => void handleCopy('full-md', docData.rawMarkdown)}
                    className="inline-flex items-center gap-1 rounded-md border border-slate-200 px-2.5 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-50"
                  >
                    {copiedId === 'full-md' ? (
                      <Check className="h-3.5 w-3.5 text-emerald-600" />
                    ) : (
                      <Copy className="h-3.5 w-3.5" />
                    )}
                    <span>{copiedId === 'full-md' ? 'Copied' : 'Copy'}</span>
                  </button>
                )}
                <button
                  type="button"
                  onClick={() => setDocModalOpen(false)}
                  aria-label="Close comparison report dialog"
                  className="p-1.5 rounded-md text-slate-600 hover:bg-slate-100"
                >
                  <X className="h-4 w-4" />
                </button>
              </div>
            </div>

            <div className="flex-1 overflow-auto p-5 bg-slate-50">
              {docLoading && (
                <div className="text-sm text-slate-500">Loading comparison report...</div>
              )}
              {docError && (
                <div className="text-sm text-red-700">
                  {docError}
                </div>
              )}
              {docData && (
                <pre className="text-xs font-mono text-slate-800 whitespace-pre-wrap break-words leading-relaxed">
                  {docData.rawMarkdown}
                </pre>
              )}
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
