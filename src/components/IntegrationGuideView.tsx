import { useCallback, useEffect, useMemo, useState } from 'react';
import {
  ArrowRight,
  Check,
  Copy,
  Download,
  FileText,
  X,
} from 'lucide-react';
import {
  BROKER_STACK_CATALOG,
  EXCEPTION_BEHAVIOR_MATRIX,
  EXCEPTION_BEST_PRACTICES,
  PRODUCTION_READINESS_CHECKLIST,
  RECIPE_SCOPE_LABELS,
  TROUBLESHOOTING_ROWS,
  buildGuideRecipes,
  type BrokerStackId,
  type DeliveryStyle,
  type GuideRecipeId,
  type PayloadStyle,
} from '../lib/integrationGuideData';
import type { ActiveView, IntegrationGuideDocResponse } from '../types';
import { ConfigOptionsReference } from './ConfigOptionsReference';

interface IntegrationGuideViewProps {
  onNavigateView: (view: ActiveView) => void;
}

type GuideSectionTab = 'recipes' | 'options' | 'troubleshooting' | 'checklist';

const SECTION_TABS: Array<{ id: GuideSectionTab; label: string }> = [
  { id: 'recipes', label: 'Integration Recipes' },
  { id: 'options', label: 'Configuration Options' },
  { id: 'troubleshooting', label: 'Troubleshooting & Errors' },
  { id: 'checklist', label: 'Production Checklist' },
];

export function IntegrationGuideView({ onNavigateView }: IntegrationGuideViewProps) {
  const [brokerStack, setBrokerStack] = useState<BrokerStackId>('NATS');
  const [sectionTab, setSectionTab] = useState<GuideSectionTab>('recipes');
  const [activeRecipeId, setActiveRecipeId] = useState<GuideRecipeId>('quickstart');
  const [payloadStyle, setPayloadStyle] = useState<PayloadStyle>('PROTOBUF');
  const [deliveryStyle, setDeliveryStyle] = useState<DeliveryStyle>('DURABLE');
  const [copiedKey, setCopiedKey] = useState<string | null>(null);
  const [checkedIds, setCheckedIds] = useState<Record<string, boolean>>({});
  const [markdownDoc, setMarkdownDoc] = useState<IntegrationGuideDocResponse | null>(null);
  const [markdownLoading, setMarkdownLoading] = useState<boolean>(false);
  const [markdownError, setMarkdownError] = useState<string | null>(null);
  const [showMarkdownModal, setShowMarkdownModal] = useState<boolean>(false);

  const activeBroker = useMemo(
    () => BROKER_STACK_CATALOG.find((b) => b.id === brokerStack) ?? BROKER_STACK_CATALOG[0],
    [brokerStack]
  );

  const recipes = useMemo(
    () => buildGuideRecipes(payloadStyle, deliveryStyle),
    [payloadStyle, deliveryStyle]
  );

  const activeRecipe = useMemo(
    () => recipes.find((r) => r.id === activeRecipeId) ?? recipes[0],
    [recipes, activeRecipeId]
  );

  const loadMarkdownDoc = useCallback(async (): Promise<IntegrationGuideDocResponse | null> => {
    if (markdownDoc) {
      return markdownDoc;
    }
    setMarkdownLoading(true);
    setMarkdownError(null);
    try {
      const res = await fetch('/api/workspace/guide');
      if (!res.ok) {
        throw new Error(`Guide API returned HTTP ${res.status}`);
      }
      const data = (await res.json()) as IntegrationGuideDocResponse;
      setMarkdownDoc(data);
      return data;
    } catch (err) {
      setMarkdownError(err instanceof Error ? err.message : 'Failed to load INTEGRATION_GUIDE.md');
      return null;
    } finally {
      setMarkdownLoading(false);
    }
  }, [markdownDoc]);

  useEffect(() => {
    void loadMarkdownDoc();
  }, [loadMarkdownDoc]);

  const handleCopyText = async (key: string, text: string) => {
    try {
      await navigator.clipboard.writeText(text);
      setCopiedKey(key);
      window.setTimeout(() => {
        setCopiedKey((current) => (current === key ? null : current));
      }, 1800);
    } catch {
      // Clipboard API unavailable in restricted contexts
    }
  };

  const handleDownloadMarkdown = async () => {
    const doc = await loadMarkdownDoc();
    if (!doc) {
      return;
    }
    const blob = new Blob([doc.rawMarkdown], { type: 'text/markdown;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = 'cvp-eventbus-v2-integration-guide.md';
    document.body.appendChild(link);
    link.click();
    link.remove();
    URL.revokeObjectURL(url);
  };

  const handleOpenMarkdownModal = () => {
    setShowMarkdownModal(true);
    if (!markdownDoc) {
      void loadMarkdownDoc();
    }
  };

  const toggleChecklistItem = (id: string) => {
    setCheckedIds((prev) => ({ ...prev, [id]: !prev[id] }));
  };

  const completedCount = PRODUCTION_READINESS_CHECKLIST.filter((item) => checkedIds[item.id]).length;

  return (
    <div className="space-y-8">
      {/* Header & Primary Guide Actions */}
      <div className="flex flex-col lg:flex-row lg:items-end justify-between gap-4 pb-6 border-b border-slate-200">
        <div className="space-y-1.5 max-w-3xl">
          <div className="text-xs text-slate-500">
            <span>com.convpack:cvp-eventbus-v2</span>
            <span aria-hidden="true"> · </span>
            <span>Java 21</span>
            <span aria-hidden="true"> · </span>
            <span>Spring Boot 4.1.1</span>
            <span aria-hidden="true"> · </span>
            <span>NATS JetStream &amp; CloudEvents v1.0</span>
          </div>
          <h1 className="text-2xl font-bold tracking-tight text-slate-900 text-balance">
            Developer Integration Guide
          </h1>
          <p className="text-sm text-slate-600 leading-relaxed">
            Shared core APIs and <code className="text-xs text-slate-800">Cvp*Exception</code> contracts apply to{' '}
            <strong className="font-semibold text-slate-800">all</strong>{' '}
            <code className="text-xs text-slate-800">CvpBrokerType</code> backends — not only NATS.io. Choose a broker tech stack below to inspect implemented guides or planned placeholders.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2 shrink-0">
          <button
            type="button"
            onClick={handleOpenMarkdownModal}
            className="inline-flex items-center gap-1.5 rounded-md border border-slate-200 bg-white px-3.5 py-2 text-xs font-medium text-slate-700 hover:bg-slate-50 transition-colors whitespace-nowrap shrink-0"
          >
            <FileText className="h-3.5 w-3.5 text-slate-500" />
            View Full Markdown
          </button>
          <button
            type="button"
            onClick={() => void handleDownloadMarkdown()}
            disabled={markdownLoading}
            className="inline-flex items-center gap-1.5 rounded-md bg-blue-600 px-3.5 py-2 text-xs font-medium text-white hover:bg-blue-700 disabled:opacity-60 transition-colors whitespace-nowrap shrink-0"
          >
            <Download className="h-3.5 w-3.5" />
            Download Guide (.md)
          </button>
        </div>
      </div>

      {/* Broker Tech Stack Selector */}
      <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-3">
        <div className="flex flex-col sm:flex-row sm:items-center gap-2">
          <span className="text-xs font-medium text-slate-600 whitespace-nowrap">Broker Stack:</span>
          <div
            role="group"
            aria-label="Broker tech stack selector"
            className="flex flex-wrap sm:inline-flex items-center gap-1 rounded-lg bg-slate-100 p-1"
          >
            {BROKER_STACK_CATALOG.map((stack) => (
              <button
                key={stack.id}
                type="button"
                aria-pressed={brokerStack === stack.id}
                onClick={() => setBrokerStack(stack.id)}
                className={`flex-1 sm:flex-initial px-2.5 sm:px-3 py-1.5 text-xs font-medium rounded-md whitespace-nowrap text-center transition-colors ${
                  brokerStack === stack.id
                    ? 'bg-white text-slate-900 shadow-xs'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                {stack.label}
              </button>
            ))}
          </div>
        </div>

        <span className="text-xs text-slate-500">
          {activeBroker.status === 'implemented'
            ? 'Reference implementation active (Core NATS + JetStream)'
            : 'Reserved placeholder — adapter not yet implemented'}
        </span>
      </div>

      {/* Planned Broker Placeholder View */}
      {activeBroker.status === 'planned' ? (
        <section
          aria-labelledby="planned-broker-heading"
          className="rounded-lg border border-slate-200 bg-white p-6 space-y-6"
        >
          <div className="space-y-1.5 max-w-3xl">
            <div className="text-xs font-mono text-slate-500">
              CvpBrokerType.{activeBroker.id} · Planned — Not yet implemented
            </div>
            <h2 id="planned-broker-heading" className="text-lg font-semibold text-slate-900">
              {activeBroker.id === 'KAFKA' ? 'Apache Kafka Integration Guide' : 'RabbitMQ Integration Guide'}
            </h2>
            <p className="text-sm text-slate-600 leading-relaxed">{activeBroker.summary}</p>
          </div>

          <div className="pt-4 border-t border-slate-100 space-y-1.5">
            <h3 className="text-xs font-semibold text-slate-800">
              Shared Core Contracts Already Ready (Apply to All Brokers)
            </h3>
            <p className="text-xs text-slate-600 leading-relaxed">
              {activeBroker.sharedContractsNote}
            </p>
          </div>

          <div className="rounded-lg border border-slate-200 overflow-x-auto">
            <table className="w-full text-left border-collapse min-w-[600px]">
              <thead>
                <tr className="border-b border-slate-200 bg-slate-50 text-xs font-semibold text-slate-700">
                  <th className="py-2.5 px-4 w-[28%]">Reserved Area</th>
                  <th className="py-2.5 px-4 w-[72%]">Planned Alignment for Future Update</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 text-xs">
                {activeBroker.plannedProtocolItems.map((item) => (
                  <tr key={item.area} className="align-top">
                    <td className="py-3 px-4 font-medium text-slate-900">{item.area}</td>
                    <td className="py-3 px-4 text-slate-600 leading-relaxed">{item.expectation}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="pt-2 flex flex-wrap items-center gap-4 text-xs">
            <button
              type="button"
              onClick={() => setBrokerStack('NATS')}
              className="inline-flex items-center gap-1.5 rounded-md bg-blue-600 px-3.5 py-2 font-medium text-white hover:bg-blue-700 transition-colors"
            >
              Return to NATS.io Reference Guide
            </button>
            <span className="text-slate-500">
              See Section {activeBroker.id === 'KAFKA' ? '14' : '15'} in{' '}
              <code className="text-slate-700">INTEGRATION_GUIDE.md</code> for the reserved Markdown outline.
            </span>
          </div>
        </section>
      ) : (
        <>
          {/* Section Navigation & Cross-Tool Links */}
          <div className="flex flex-col lg:flex-row lg:items-center justify-between gap-3">
            <div
              role="tablist"
              aria-label="Integration guide sections"
          className="grid grid-cols-2 sm:inline-flex items-center gap-1 rounded-lg bg-slate-100 p-1"
        >
          {SECTION_TABS.map((tab) => (
            <button
              key={tab.id}
              type="button"
              role="tab"
              aria-selected={sectionTab === tab.id}
              onClick={() => setSectionTab(tab.id)}
              className={`px-3 py-1.5 text-xs font-medium rounded-md whitespace-nowrap shrink-0 text-center ${
                sectionTab === tab.id
                  ? 'bg-white text-slate-900 shadow-xs'
                  : 'text-slate-600 hover:text-slate-900'
              }`}
            >
              {tab.label}
              {tab.id === 'checklist' && (
                <span className="ml-1.5 font-mono text-[11px] text-slate-500 tabular-nums">
                  {completedCount}/{PRODUCTION_READINESS_CHECKLIST.length}
                </span>
              )}
            </button>
          ))}
        </div>

        <div className="flex flex-wrap items-center gap-4 text-xs">
          <button
            type="button"
            onClick={() => onNavigateView('yaml')}
            className="inline-flex items-center gap-1 font-medium text-blue-700 hover:text-blue-800 whitespace-nowrap"
          >
            Open YAML Generator
            <ArrowRight className="h-3.5 w-3.5" />
          </button>
          <button
            type="button"
            onClick={() => onNavigateView('customizer')}
            className="inline-flex items-center gap-1 font-medium text-blue-700 hover:text-blue-800 whitespace-nowrap"
          >
            Open Customizer Builder
            <ArrowRight className="h-3.5 w-3.5" />
          </button>
        </div>
      </div>

      {/* TAB 1: Interactive Recipes */}
      {sectionTab === 'recipes' && (
        <div className="space-y-6">
          {/* Scenario Controls */}
          <div className="rounded-lg border border-slate-200 bg-white px-4 sm:px-5 py-4 flex flex-col lg:flex-row lg:items-center justify-between gap-4">
            <div className="space-y-0.5">
              <h2 className="text-sm font-semibold text-slate-900">
                Tailor Code Samples to Your Service
              </h2>
              <p className="text-xs text-slate-500">
                Switch payload serialization and broker delivery mode to adapt publisher, handler, and YAML snippets live.
              </p>
            </div>

            <div className="flex flex-col sm:flex-row sm:flex-wrap sm:items-center gap-3 sm:gap-4">
              <div className="flex flex-col sm:flex-row sm:items-center gap-1.5 sm:gap-2">
                <span className="text-xs font-medium text-slate-600 whitespace-nowrap">Payload:</span>
                <div
                  role="group"
                  aria-label="Payload serialization style"
                  className="grid grid-cols-3 sm:inline-flex items-center gap-1 rounded-lg bg-slate-100 p-1"
                >
                  {(['PROTOBUF', 'JSON', 'RAW'] as const).map((style) => (
                    <button
                      key={style}
                      type="button"
                      onClick={() => setPayloadStyle(style)}
                      className={`px-2.5 py-1 text-xs font-medium rounded-md whitespace-nowrap ${
                        payloadStyle === style
                          ? 'bg-white text-slate-900 shadow-xs'
                          : 'text-slate-600 hover:text-slate-900'
                      }`}
                    >
                      {style === 'PROTOBUF' ? 'Protobuf' : style === 'JSON' ? 'JSON' : 'Raw Bytes'}
                    </button>
                  ))}
                </div>
              </div>

              <div className="flex flex-col sm:flex-row sm:items-center gap-1.5 sm:gap-2">
                <span className="text-xs font-medium text-slate-600 whitespace-nowrap">Delivery:</span>
                <div
                  role="group"
                  aria-label="Delivery guarantee style"
                  className="grid grid-cols-2 sm:inline-flex items-center gap-1 rounded-lg bg-slate-100 p-1"
                >
                  {(['DURABLE', 'FIRE_AND_FORGET'] as const).map((mode) => (
                    <button
                      key={mode}
                      type="button"
                      onClick={() => setDeliveryStyle(mode)}
                      className={`px-2.5 py-1 text-xs font-medium rounded-md whitespace-nowrap ${
                        deliveryStyle === mode
                          ? 'bg-white text-slate-900 shadow-xs'
                          : 'text-slate-600 hover:text-slate-900'
                      }`}
                    >
                      {mode === 'DURABLE' ? 'Durable (JetStream)' : 'Fire-and-Forget'}
                    </button>
                  ))}
                </div>
              </div>
            </div>
          </div>

          {/* 2-Column Recipe Navigator + Code Workspace */}
          <div className="grid grid-cols-1 lg:grid-cols-12 gap-6 items-start">
            {/* Step List */}
            <nav
              aria-label="Integration steps"
              className="lg:col-span-4 rounded-lg border border-slate-200 bg-white divide-y divide-slate-100 overflow-hidden"
            >
              {recipes.map((recipe) => {
                const selected = recipe.id === activeRecipe.id;
                return (
                  <button
                    key={recipe.id}
                    type="button"
                    onClick={() => setActiveRecipeId(recipe.id)}
                    className={`w-full text-left px-4 py-3 transition-colors flex items-start gap-3 ${
                      selected
                        ? 'bg-blue-50/70 text-blue-900'
                        : 'bg-white text-slate-700 hover:bg-slate-50'
                    }`}
                  >
                    <span
                      className={`font-mono text-xs tabular-nums pt-0.5 shrink-0 ${
                        selected ? 'font-semibold text-blue-700' : 'text-slate-400'
                      }`}
                    >
                      {recipe.stepNumber}.
                    </span>
                    <div className="min-w-0">
                      <div className={`text-sm font-medium ${selected ? 'text-blue-800' : 'text-slate-900'}`}>
                        {recipe.title}
                      </div>
                      <p className="text-xs text-slate-500 mt-0.5 line-clamp-2">
                        {recipe.summary}
                      </p>
                    </div>
                  </button>
                );
              })}
            </nav>

            {/* Recipe Details & Code Snippets */}
            <div className="lg:col-span-8 space-y-5">
              <div className="rounded-lg border border-slate-200 bg-white p-5 space-y-4">
                <div>
                  <div className="text-xs text-slate-500 font-mono tabular-nums">
                    Step {activeRecipe.stepNumber} of 08
                    <span aria-hidden="true"> · </span>
                    {RECIPE_SCOPE_LABELS[activeRecipe.id]}
                    <span aria-hidden="true"> · </span>
                    {payloadStyle}
                    <span aria-hidden="true"> · </span>
                    {deliveryStyle === 'DURABLE' ? 'JetStream Durable' : 'Core NATS Fire-and-Forget'}
                  </div>
                  <h3 className="text-lg font-semibold text-slate-900 mt-1">
                    {activeRecipe.title}
                  </h3>
                  <p className="text-sm text-slate-600 mt-1 leading-relaxed">
                    {activeRecipe.summary}
                  </p>
                </div>

                <div className="pt-3 border-t border-slate-100">
                  <h4 className="text-xs font-semibold text-slate-800">Why this matters for developers</h4>
                  <p className="text-xs text-slate-600 mt-1 leading-relaxed">
                    {activeRecipe.developerWhy}
                  </p>
                </div>

                <div className="pt-3 border-t border-slate-100">
                  <h4 className="text-xs font-semibold text-slate-800">Key rules &amp; defaults</h4>
                  <ul className="mt-2 space-y-1.5 text-xs text-slate-700 list-disc pl-4">
                    {activeRecipe.keyTakeaways.map((point) => (
                      <li key={point} className="leading-relaxed">
                        {point}
                      </li>
                    ))}
                  </ul>
                </div>
              </div>

              {activeRecipe.blocks.map((block) => {
                const blockKey = `${activeRecipe.id}-${block.filename}`;
                const isCopied = copiedKey === blockKey;
                return (
                  <div
                    key={blockKey}
                    className="rounded-lg border border-slate-200 bg-white overflow-hidden"
                  >
                    <div className="flex items-center justify-between gap-4 border-b border-slate-200 bg-slate-50 px-4 py-2.5">
                      <div className="text-xs font-mono text-slate-700 truncate">
                        {block.filename}
                        <span className="text-slate-400"> · {block.language}</span>
                      </div>
                      <button
                        type="button"
                        onClick={() => void handleCopyText(blockKey, block.code)}
                        aria-label={`Copy ${block.filename}`}
                        className="inline-flex items-center gap-1.5 rounded-md border border-slate-200 bg-white px-2.5 py-1 text-xs font-medium text-slate-700 hover:bg-slate-100 transition-colors whitespace-nowrap shrink-0"
                      >
                        {isCopied ? (
                          <Check className="h-3.5 w-3.5 text-emerald-600" />
                        ) : (
                          <Copy className="h-3.5 w-3.5" />
                        )}
                        {isCopied ? 'Copied' : 'Copy'}
                      </button>
                    </div>
                    <div className="p-4 overflow-x-auto">
                      <pre className="text-xs leading-relaxed font-mono text-slate-800 whitespace-pre">
                        {block.code}
                      </pre>
                    </div>
                  </div>
                );
              })}
            </div>
          </div>
        </div>
      )}

      {/* TAB 2: Searchable Configuration Reference */}
      {sectionTab === 'options' && <ConfigOptionsReference />}

      {/* TAB 3: Cvp*Exception Matrix, Best Practices & Troubleshooting */}
      {sectionTab === 'troubleshooting' && (
        <div className="space-y-8">
          {/* Cvp*Exception Behavior Matrix */}
          <section aria-labelledby="exception-matrix-heading" className="space-y-4">
            <div>
              <h3 id="exception-matrix-heading" className="text-base font-semibold text-slate-900">
                Cvp*Exception Contract &amp; Runtime Behavior Matrix
              </h3>
              <p className="text-sm text-slate-600 mt-0.5">
                Shared across all <code className="text-xs text-slate-800">CvpBrokerType</code> backends. Table below documents the verified <strong className="font-medium text-slate-800">NATS.io</strong> runtime behavior.
              </p>
            </div>

            <div className="rounded-lg border border-slate-200 bg-white overflow-x-auto">
              <table className="w-full text-left border-collapse min-w-[820px]">
                <thead>
                  <tr className="border-b border-slate-200 bg-slate-50 text-xs font-semibold text-slate-700">
                    <th className="py-2.5 px-4 w-[24%]">Exception &amp; Hierarchy</th>
                    <th className="py-2.5 px-4 w-[28%]">Durable (JetStream Pull)</th>
                    <th className="py-2.5 px-4 w-[22%]">Non-Durable (Core NATS)</th>
                    <th className="py-2.5 px-4 w-[26%]">Startup / Publisher / Store</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100 text-xs">
                  {EXCEPTION_BEHAVIOR_MATRIX.map((row) => (
                    <tr key={row.exceptionClass} className="hover:bg-slate-50/70 align-top">
                      <td className="py-3 px-4">
                        <div className="font-mono text-[11px] font-semibold text-slate-900">
                          {row.exceptionClass}
                        </div>
                        <div className="text-[11px] text-slate-500 mt-0.5 font-mono">
                          extends {row.extendsClass}
                        </div>
                      </td>
                      <td className="py-3 px-4 text-slate-700 leading-relaxed">
                        {row.durableBehavior}
                      </td>
                      <td className="py-3 px-4 text-slate-600 leading-relaxed">
                        {row.nonDurableBehavior}
                      </td>
                      <td className="py-3 px-4 text-slate-600 leading-relaxed">
                        {row.startupPublisherStore}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>

          {/* Developer Best Practices */}
          <section aria-labelledby="exception-practices-heading" className="grid grid-cols-1 lg:grid-cols-2 gap-4">
            <div className="rounded-lg border border-slate-200 bg-white p-5 space-y-3">
              <h3 id="exception-practices-heading" className="text-sm font-semibold text-slate-900">
                Recommended Practices
              </h3>
              <ul className="space-y-2 text-xs text-slate-700 list-disc pl-4 leading-relaxed">
                {EXCEPTION_BEST_PRACTICES.doItems.map((item) => (
                  <li key={item}>{item}</li>
                ))}
              </ul>
            </div>

            <div className="rounded-lg border border-slate-200 bg-white p-5 space-y-3">
              <h3 className="text-sm font-semibold text-slate-900">Common Pitfalls to Avoid</h3>
              <ul className="space-y-2 text-xs text-slate-700 list-disc pl-4 leading-relaxed">
                {EXCEPTION_BEST_PRACTICES.avoidItems.map((item) => (
                  <li key={item}>{item}</li>
                ))}
              </ul>
            </div>
          </section>

          {/* Startup Validation & Runtime Troubleshooting */}
          <section aria-labelledby="troubleshooting-heading" className="space-y-4">
            <div>
              <h3 id="troubleshooting-heading" className="text-base font-semibold text-slate-900">
                Startup Validation Errors &amp; Runtime Troubleshooting
              </h3>
              <p className="text-sm text-slate-600 mt-0.5">
                Common fail-fast <code className="text-xs text-slate-800">CvpInvalidEventHandlerException</code> messages and runtime pitfalls with direct fixes.
              </p>
            </div>

            <div className="rounded-lg border border-slate-200 bg-white overflow-x-auto">
              <table className="w-full text-left border-collapse min-w-[740px]">
                <thead>
                  <tr className="border-b border-slate-200 bg-slate-50 text-xs font-semibold text-slate-700">
                    <th className="py-2.5 px-4 w-[36%]">Error / Symptom</th>
                    <th className="py-2.5 px-4 w-[30%]">Root Cause</th>
                    <th className="py-2.5 px-4 w-[34%]">Recommended Fix</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100 text-xs">
                  {TROUBLESHOOTING_ROWS.map((row) => (
                    <tr key={row.symptom} className="hover:bg-slate-50/70 align-top">
                      <td className="py-3 px-4 font-mono text-[11px] text-slate-900 leading-relaxed">
                        {row.symptom}
                      </td>
                      <td className="py-3 px-4 text-slate-600 leading-relaxed">
                        {row.cause}
                      </td>
                      <td className="py-3 px-4 text-slate-800 leading-relaxed">
                        {row.resolution}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
        </div>
      )}

      {/* TAB 4: Production Readiness Checklist */}
      {sectionTab === 'checklist' && (
        <section aria-labelledby="checklist-heading" className="space-y-4">
          <div className="flex flex-wrap items-end justify-between gap-4">
            <div>
              <h3 id="checklist-heading" className="text-base font-semibold text-slate-900">
                Production Go-Live Checklist
              </h3>
              <p className="text-sm text-slate-600 mt-0.5">
                Verify these eight operational invariants before promoting a service using{' '}
                <code className="text-xs text-slate-800">cvp-eventbus-v2</code> to production.
              </p>
            </div>
            <div className="flex items-center gap-3">
              <span className="text-xs font-mono text-slate-700 tabular-nums">
                {completedCount} of {PRODUCTION_READINESS_CHECKLIST.length} verified
              </span>
              {completedCount > 0 && (
                <button
                  type="button"
                  onClick={() => setCheckedIds({})}
                  className="text-xs font-medium text-slate-600 hover:text-slate-900 underline"
                >
                  Reset
                </button>
              )}
            </div>
          </div>

          <div className="rounded-lg border border-slate-200 bg-white divide-y divide-slate-100">
            {PRODUCTION_READINESS_CHECKLIST.map((item) => {
              const checked = Boolean(checkedIds[item.id]);
              return (
                <label
                  key={item.id}
                  htmlFor={`check-${item.id}`}
                  className="flex items-start gap-3.5 px-5 py-4 cursor-pointer hover:bg-slate-50/70 transition-colors"
                >
                  <input
                    id={`check-${item.id}`}
                    type="checkbox"
                    checked={checked}
                    onChange={() => toggleChecklistItem(item.id)}
                    className="mt-0.5 h-4 w-4 rounded border-slate-300 text-blue-600 focus:ring-blue-600 shrink-0"
                  />
                  <div className="min-w-0">
                    <div className="text-[11px] text-slate-500">{item.category}</div>
                    <div
                      className={`text-sm font-medium mt-0.5 ${
                        checked ? 'line-through text-slate-400' : 'text-slate-900'
                      }`}
                    >
                      {item.title}
                    </div>
                    <p className="text-xs text-slate-600 mt-1 leading-relaxed">{item.detail}</p>
                  </div>
                </label>
              );
            })}
          </div>
        </section>
      )}
        </>
      )}

      {/* Full Markdown Viewer Modal */}
      {showMarkdownModal && (
        <div
          role="dialog"
          aria-modal="true"
          aria-labelledby="markdown-modal-title"
          className="fixed inset-0 z-50 flex items-center justify-center bg-slate-900/50 p-4"
        >
          <div className="w-full max-w-4xl max-h-[85vh] rounded-lg border border-slate-200 bg-white flex flex-col overflow-hidden">
            <div className="flex items-center justify-between gap-4 border-b border-slate-200 bg-slate-50 px-5 py-3.5 shrink-0">
              <div className="min-w-0">
                <h2 id="markdown-modal-title" className="text-sm font-semibold text-slate-900 truncate">
                  {markdownDoc?.sourcePath ?? 'cvp-eventbus-v2/docs/INTEGRATION_GUIDE.md'}
                </h2>
                <p className="text-xs text-slate-500">
                  Live repository markdown source synced with this workspace
                </p>
              </div>

              <div className="flex items-center gap-2 shrink-0">
                {markdownDoc && (
                  <button
                    type="button"
                    onClick={() => void handleCopyText('full-md', markdownDoc.rawMarkdown)}
                    className="inline-flex items-center gap-1.5 rounded-md border border-slate-200 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-100 transition-colors whitespace-nowrap"
                  >
                    {copiedKey === 'full-md' ? (
                      <Check className="h-3.5 w-3.5 text-emerald-600" />
                    ) : (
                      <Copy className="h-3.5 w-3.5" />
                    )}
                    {copiedKey === 'full-md' ? 'Copied Markdown' : 'Copy Markdown'}
                  </button>
                )}
                <button
                  type="button"
                  onClick={() => setShowMarkdownModal(false)}
                  aria-label="Close markdown viewer"
                  className="inline-flex items-center justify-center rounded-md border border-slate-200 bg-white p-1.5 text-slate-600 hover:bg-slate-100 transition-colors"
                >
                  <X className="h-4 w-4" />
                </button>
              </div>
            </div>

            <div className="flex-1 min-h-0 overflow-y-auto p-5">
              {markdownLoading && (
                <p className="text-xs text-slate-500">Loading INTEGRATION_GUIDE.md...</p>
              )}
              {markdownError && (
                <p className="text-xs text-red-700">{markdownError}</p>
              )}
              {markdownDoc && (
                <pre className="text-xs leading-relaxed font-mono text-slate-800 whitespace-pre-wrap break-words">
                  {markdownDoc.rawMarkdown}
                </pre>
              )}
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
