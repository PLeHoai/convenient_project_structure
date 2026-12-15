import { useCallback, useEffect, useState } from 'react';
import {
  BookOpen,
  FileCode2,
  GitBranch,
  Layers,
  Network,
  RefreshCw,
  SlidersHorizontal,
} from 'lucide-react';
import { ArchitectureView } from './components/ArchitectureView';
import { CloudEventsWireView } from './components/CloudEventsWireView';
import { CustomizerWorkbench } from './components/CustomizerWorkbench';
import { OverviewView } from './components/OverviewView';
import { SequenceFlowsView } from './components/SequenceFlowsView';
import { SpringYamlView } from './components/SpringYamlView';
import type { ActiveView, EventBusVersion, WorkspaceSummaryResponse } from './types';

const NAV_ITEMS: Array<{ id: ActiveView; label: string; icon: typeof Layers }> = [
  { id: 'overview', label: 'Modules & Proto', icon: Layers },
  { id: 'architecture', label: 'Architecture & ADRs', icon: BookOpen },
  { id: 'sequences', label: 'Sequence Flows', icon: GitBranch },
  { id: 'customizer', label: 'Customizer Builder', icon: SlidersHorizontal },
  { id: 'wire', label: 'CloudEvents & Raw Wire', icon: Network },
  { id: 'yaml', label: 'Spring YAML', icon: FileCode2 },
];

const VIEW_TITLES: Record<ActiveView, string> = {
  overview: 'Modules & Proto',
  architecture: 'Architecture & ADRs',
  sequences: 'Sequence Flows',
  customizer: 'Customizer Builder',
  wire: 'CloudEvents & Raw Wire',
  yaml: 'Spring YAML',
};

export default function App() {
  const [activeView, setActiveView] = useState<ActiveView>('overview');
  const [version, setVersion] = useState<EventBusVersion>('v2');
  const [summary, setSummary] = useState<WorkspaceSummaryResponse | null>(null);
  const [loading, setLoading] = useState<boolean>(true);
  const [error, setError] = useState<string | null>(null);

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
    window.scrollTo({ top: 0, behavior: 'instant' });
  };

  return (
    <div className="min-h-screen flex bg-slate-50 text-slate-900">
      {/* Sidebar Navigation — sticky to viewport with internal scroll overflow */}
      <aside className="sticky top-0 self-start h-screen w-64 shrink-0 border-r border-slate-200 bg-white flex flex-col">
        <div className="h-14 shrink-0 flex items-center justify-between px-5 border-b border-slate-200">
          <span className="text-base font-bold tracking-tight text-slate-900 whitespace-nowrap">
            CVP EventBus
          </span>
          <span className="text-xs font-mono font-semibold text-blue-700">{version}</span>
        </div>

        <nav
          aria-label="Explorer sections"
          className="flex-1 min-h-0 overflow-y-auto overscroll-contain p-3 space-y-1"
        >
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            const active = activeView === item.id;
            return (
              <button
                key={item.id}
                type="button"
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
        </nav>

        <div className="shrink-0 border-t border-slate-200 px-4 py-3 text-[11px] text-slate-500 whitespace-nowrap">
          Java 21 · Boot 4.1 · CloudEvents 5.1
        </div>
      </aside>

      {/* Main Content Area */}
      <div className="flex-1 min-w-0 flex flex-col">
        <header className="sticky top-0 z-10 h-14 border-b border-slate-200 bg-white/95 backdrop-blur-xs px-6 flex items-center justify-between gap-6">
          <div className="flex items-center gap-2 text-sm text-slate-500 whitespace-nowrap truncate">
            <span>com.convpack</span>
            <span aria-hidden="true">/</span>
            <span className="font-mono text-xs text-slate-600">
              {version === 'v2' ? 'cvp-eventbus-v2' : 'cvp-eventbus'}
            </span>
            <span aria-hidden="true">/</span>
            <span className="font-medium text-slate-900">{VIEW_TITLES[activeView]}</span>
          </div>

          <div className="flex items-center gap-3 shrink-0">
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
              className="inline-flex items-center gap-1.5 rounded-md bg-blue-600 px-3.5 py-1.5 text-xs font-medium text-white hover:bg-blue-700 disabled:opacity-60 transition-colors whitespace-nowrap shrink-0"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
              Refresh Workspace
            </button>
          </div>
        </header>

        <main className="flex-1 max-w-6xl w-full mx-auto px-6 py-8">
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
          {activeView === 'customizer' && <CustomizerWorkbench />}
          {activeView === 'wire' && <CloudEventsWireView />}
          {activeView === 'yaml' && <SpringYamlView />}
        </main>
      </div>
    </div>
  );
}
