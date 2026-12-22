import { useCallback, useEffect, useState } from 'react';
import {
  ArrowLeft,
  ArrowRight,
  BookMarked,
  BookOpen,
  FileCode2,
  GitBranch,
  Layers,
  Menu,
  Network,
  RefreshCw,
  Scale,
  SlidersHorizontal,
  X,
} from 'lucide-react';
import { ArchitectureView } from './components/ArchitectureView';
import { CloudEventsWireView } from './components/CloudEventsWireView';
import { CustomizerWorkbench } from './components/CustomizerWorkbench';
import { IntegrationGuideView } from './components/IntegrationGuideView';
import { OverviewView } from './components/OverviewView';
import { SequenceFlowsView } from './components/SequenceFlowsView';
import { SpringYamlView } from './components/SpringYamlView';
import { VersionComparisonView } from './components/VersionComparisonView';
import { NAV_GROUPS, findNavItem, getAdjacentNavItems } from './lib/navigation';
import type { ActiveView, EventBusVersion, WorkspaceSummaryResponse } from './types';

const NAV_ICONS: Record<ActiveView, typeof Layers> = {
  overview: Layers,
  architecture: BookOpen,
  sequences: GitBranch,
  wire: Network,
  comparison: Scale,
  customizer: SlidersHorizontal,
  yaml: FileCode2,
  guide: BookMarked,
};

export default function App() {
  const [activeView, setActiveView] = useState<ActiveView>('overview');
  const [version, setVersion] = useState<EventBusVersion>('v2');
  const [summary, setSummary] = useState<WorkspaceSummaryResponse | null>(null);
  const [loading, setLoading] = useState<boolean>(true);
  const [error, setError] = useState<string | null>(null);
  const [mobileMenuOpen, setMobileMenuOpen] = useState<boolean>(false);

  const loadWorkspace = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await fetch('/api/workspace/summary');
      if (!res.ok) {
        throw new Error(`Workspace API returned HTTP ${res.status}`);
      }
      const data = (await res.json()) as WorkspaceSummaryResponse;
      setSummary(data);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load workspace summary');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadWorkspace();
  }, [loadWorkspace]);

  const handleSelectView = (view: ActiveView) => {
    setActiveView(view);
    setMobileMenuOpen(false);
    window.scrollTo({ top: 0, behavior: 'instant' });
  };

  const activeItem = findNavItem(activeView);
  const { previous: prevItem, next: nextItem } = getAdjacentNavItems(activeView);

  const renderNavGroups = (prefix: string) =>
    NAV_GROUPS.map((group, groupIndex) => {
      const headingId = `${prefix}-nav-group-${group.id}`;
      return (
        <div
          key={group.id}
          role="group"
          aria-labelledby={headingId}
          className={groupIndex > 0 ? 'mt-4 pt-4 border-t border-slate-100' : ''}
        >
          <div
            id={headingId}
            className="px-3 mb-1.5 text-[11px] font-semibold uppercase tracking-wider text-slate-400 select-none"
          >
            {group.label}
          </div>
          <div className="space-y-0.5">
            {group.items.map((item) => {
              const Icon = NAV_ICONS[item.id];
              const active = activeView === item.id;
              return (
                <button
                  key={item.id}
                  type="button"
                  aria-current={active ? 'page' : undefined}
                  onClick={() => handleSelectView(item.id)}
                  className={`w-full flex items-center gap-2.5 px-3 py-2 rounded-md text-sm font-medium transition-colors whitespace-nowrap ${
                    active
                      ? 'bg-blue-50 text-blue-700'
                      : 'text-slate-600 hover:bg-slate-100 hover:text-slate-900'
                  }`}
                >
                  <Icon className="h-4 w-4 shrink-0" />
                  <span>{item.label}</span>
                </button>
              );
            })}
          </div>
        </div>
      );
    });

  return (
    <div className="min-h-screen flex bg-slate-50 text-slate-900">
      {/* Desktop Sidebar Navigation */}
      <aside className="hidden md:flex sticky top-0 self-start h-screen w-64 shrink-0 border-r border-slate-200 bg-white flex-col">
        <div className="h-14 shrink-0 flex items-center justify-between px-5 border-b border-slate-200">
          <span className="text-base font-bold tracking-tight text-slate-900 whitespace-nowrap">
            CVP EventBus
          </span>
          <span className="text-xs font-mono font-semibold text-blue-700">{version}</span>
        </div>

        <nav
          aria-label="Explorer sections"
          className="flex-1 min-h-0 overflow-y-auto overscroll-contain p-3"
        >
          {renderNavGroups('desktop')}
        </nav>

        <div className="shrink-0 border-t border-slate-200 px-4 py-3 text-[11px] text-slate-500 whitespace-nowrap">
          Java 21 · Boot 4.1 · CloudEvents 5.1
        </div>
      </aside>

      {/* Mobile Navigation Drawer */}
      {mobileMenuOpen && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="Navigation menu"
          className="fixed inset-0 z-50 flex md:hidden bg-slate-900/40"
        >
          <div className="w-64 max-w-[80vw] h-full bg-white border-r border-slate-200 flex flex-col">
            <div className="h-14 shrink-0 flex items-center justify-between px-4 border-b border-slate-200">
              <span className="text-base font-bold tracking-tight text-slate-900 whitespace-nowrap">
                CVP EventBus
              </span>
              <button
                type="button"
                onClick={() => setMobileMenuOpen(false)}
                aria-label="Close navigation menu"
                className="p-1.5 rounded-md text-slate-600 hover:bg-slate-100"
              >
                <X className="h-4 w-4" />
              </button>
            </div>
            <nav
              aria-label="Mobile explorer sections"
              className="flex-1 min-h-0 overflow-y-auto p-3"
            >
              {renderNavGroups('mobile')}
            </nav>
          </div>
        </div>
      )}

      {/* Main Content Area */}
      <div className="flex-1 min-w-0 flex flex-col">
        <header className="sticky top-0 z-10 h-14 border-b border-slate-200 bg-white/95 backdrop-blur-xs px-4 md:px-6 flex items-center justify-between gap-4">
          <div className="flex items-center gap-2 min-w-0">
            <button
              type="button"
              onClick={() => setMobileMenuOpen(true)}
              aria-label="Open navigation menu"
              className="md:hidden inline-flex items-center justify-center rounded-md border border-slate-200 p-1.5 text-slate-700 hover:bg-slate-100 shrink-0"
            >
              <Menu className="h-4 w-4" />
            </button>

            <div className="flex items-center gap-2 text-sm text-slate-500 whitespace-nowrap truncate">
              <span className="hidden lg:inline font-mono text-xs text-slate-500">
                {version === 'v2' ? 'cvp-eventbus-v2' : 'cvp-eventbus'}
              </span>
              <span className="hidden lg:inline" aria-hidden="true">/</span>
              <span className="hidden md:inline text-xs font-medium text-slate-500">
                {activeItem.groupLabel}
              </span>
              <span className="hidden md:inline" aria-hidden="true">/</span>
              <span className="font-medium text-slate-900 truncate">{activeItem.label}</span>
            </div>
          </div>

          <div className="flex items-center gap-2 sm:gap-3 shrink-0">
            <div
              role="group"
              aria-label="EventBus version selector"
              className="inline-flex items-center gap-1 rounded-lg bg-slate-100 p-1"
            >
              {(['v2', 'v1'] as const).map((v) => (
                <button
                  key={v}
                  type="button"
                  onClick={() => setVersion(v)}
                  className={`px-2.5 py-1 text-xs font-mono font-medium rounded-md transition-colors whitespace-nowrap ${
                    version === v
                      ? 'bg-white text-slate-900 shadow-xs'
                      : 'text-slate-600 hover:text-slate-900'
                  }`}
                >
                  {v}
                </button>
              ))}
            </div>

            <button
              type="button"
              onClick={() => void loadWorkspace()}
              disabled={loading}
              aria-label="Refresh Workspace"
              className="inline-flex items-center gap-1.5 rounded-md bg-blue-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-blue-700 disabled:opacity-60 transition-colors whitespace-nowrap shrink-0"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
              <span className="hidden sm:inline">Refresh Workspace</span>
            </button>
          </div>
        </header>

        <main className="flex-1 max-w-6xl w-full mx-auto px-4 md:px-6 py-6 md:py-8 flex flex-col">
          <div className="flex-1">
            {activeView === 'overview' && (
              <OverviewView
                version={version}
                onVersionChange={setVersion}
                summary={summary}
                loading={loading}
                error={error}
                onRetry={() => void loadWorkspace()}
              />
            )}
            {activeView === 'architecture' && (
              <ArchitectureView version={version} onVersionChange={setVersion} />
            )}
            {activeView === 'sequences' && (
              <SequenceFlowsView version={version} onVersionChange={setVersion} />
            )}
            {activeView === 'wire' && <CloudEventsWireView />}
            {activeView === 'comparison' && (
              <VersionComparisonView onNavigateView={handleSelectView} />
            )}
            {activeView === 'customizer' && <CustomizerWorkbench />}
            {activeView === 'yaml' && <SpringYamlView />}
            {activeView === 'guide' && (
              <IntegrationGuideView onNavigateView={handleSelectView} />
            )}
          </div>

          {/* Learning-Path Previous / Next Footer */}
          <nav
            aria-label="Section pagination"
            className="mt-10 pt-5 border-t border-slate-200 flex items-center justify-between gap-4"
          >
            <div className="min-w-0">
              {prevItem && (
                <button
                  type="button"
                  onClick={() => handleSelectView(prevItem.id)}
                  className="group inline-flex flex-col items-start text-left"
                >
                  <span className="text-[11px] text-slate-400">
                    Previous{prevItem.group !== activeItem.group ? ` · ${prevItem.groupLabel}` : ''}
                  </span>
                  <span className="inline-flex items-center gap-1.5 text-sm font-medium text-slate-700 group-hover:text-blue-700 transition-colors">
                    <ArrowLeft className="h-3.5 w-3.5 shrink-0" />
                    <span className="truncate">{prevItem.label}</span>
                  </span>
                </button>
              )}
            </div>

            <div className="min-w-0 text-right">
              {nextItem && (
                <button
                  type="button"
                  onClick={() => handleSelectView(nextItem.id)}
                  className="group inline-flex flex-col items-end text-right"
                >
                  <span className="text-[11px] text-slate-400">
                    Next{nextItem.group !== activeItem.group ? ` · ${nextItem.groupLabel}` : ''}
                  </span>
                  <span className="inline-flex items-center gap-1.5 text-sm font-medium text-slate-700 group-hover:text-blue-700 transition-colors">
                    <span className="truncate">{nextItem.label}</span>
                    <ArrowRight className="h-3.5 w-3.5 shrink-0" />
                  </span>
                </button>
              )}
            </div>
          </nav>
        </main>
      </div>
    </div>
  );
}
