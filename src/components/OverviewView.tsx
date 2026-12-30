import { useEffect, useMemo, useState } from 'react';
import { Check, Copy, RefreshCw, Search } from 'lucide-react';
import type { EventBusVersion, WorkspaceFileItem, WorkspaceSummaryResponse } from '../types';

interface OverviewViewProps {
  version: EventBusVersion;
  onVersionChange: (version: EventBusVersion) => void;
  summary: WorkspaceSummaryResponse | null;
  loading: boolean;
  error: string | null;
  onRetry: () => void;
}

const MODULE_DESCRIPTIONS: Record<string, string> = {
  'cvp-eventbus-v2':
    'Declarative CloudEvents v1.0 & RawEvent EventBus, NATS customizers, stream initializers, two-phase idempotency & self-healing managers',
  proto: 'Repository-root .proto schema definitions compiled at build time by cvp-proto',
  'cvp-proto': 'Build-time protoc codegen from root ./proto + cached Parser<?> registry',
  'cvp-eventbus':
    'EventBus v1 with explicit AckContext, JSON/Protobuf serializers, and NATS/Console/Kafka adapters',
  'cvp-common': 'Shared platform utilities, datetime config, and base repository abstractions',
  'cvp-security': 'Spring Security filter chain and user security auto-configuration',
  'app-construct':
    'Reusable Spring Boot service blueprint (com.convpack.app_construct.*) for scaffolding new repositories and skills',
};

const DEFAULT_FILE_BY_VERSION: Record<EventBusVersion, string> = {
  v2: 'cvp-eventbus-v2/src/main/java/com/convpack/eventbus/v2/broker/nats/CvpNatsHandlerConfigCustomizer.java',
  v1: 'cvp-eventbus/src/main/java/com/convpack/eventbus/broker/nats/NatsHandlerConfigCustomizer.java',
};

export function OverviewView({
  version,
  onVersionChange,
  summary,
  loading,
  error,
  onRetry,
}: OverviewViewProps) {
  const [moduleFilter, setModuleFilter] = useState<string>(
    version === 'v2' ? 'cvp-eventbus-v2' : 'cvp-eventbus'
  );
  const [searchQuery, setSearchQuery] = useState<string>('');
  const [selectedFile, setSelectedFile] = useState<string>(DEFAULT_FILE_BY_VERSION[version]);
  const [fileContent, setFileContent] = useState<string>('');
  const [fileLoading, setFileLoading] = useState<boolean>(false);
  const [fileError, setFileError] = useState<string | null>(null);
  const [copied, setCopied] = useState<boolean>(false);

  useEffect(() => {
    setModuleFilter(version === 'v2' ? 'cvp-eventbus-v2' : 'cvp-eventbus');
    setSelectedFile(DEFAULT_FILE_BY_VERSION[version]);
  }, [version]);

  const filteredFiles = useMemo(() => {
    if (!summary) return [];
    const q = searchQuery.trim().toLowerCase();
    return summary.files.filter((file) => {
      const matchesModule = moduleFilter === 'all' || file.module === moduleFilter;
      const matchesQuery =
        q.length === 0 ||
        file.path.toLowerCase().includes(q) ||
        file.name.toLowerCase().includes(q);
      return matchesModule && matchesQuery;
    });
  }, [summary, moduleFilter, searchQuery]);

  useEffect(() => {
    if (!selectedFile) return;
    let cancelled = false;
    setFileLoading(true);
    setFileError(null);

    fetch(`/api/workspace/file?path=${encodeURIComponent(selectedFile)}`)
      .then(async (res) => {
        if (!res.ok) {
          throw new Error(`Unable to read ${selectedFile}`);
        }
        return (await res.json()) as { content: string };
      })
      .then((data) => {
        if (!cancelled) {
          setFileContent(data.content);
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setFileError(err instanceof Error ? err.message : 'Failed to load file');
          setFileContent('');
        }
      })
      .finally(() => {
        if (!cancelled) {
          setFileLoading(false);
        }
      });

    return () => {
      cancelled = true;
    };
  }, [selectedFile]);

  const handleCopyFile = async () => {
    if (!fileContent) return;
    await navigator.clipboard.writeText(fileContent);
    setCopied(true);
    window.setTimeout(() => setCopied(false), 1800);
  };

  if (loading && !summary) {
    return (
      <div className="space-y-6">
        <div className="h-28 rounded-lg border border-slate-200 bg-white animate-pulse" />
        <div className="h-64 rounded-lg border border-slate-200 bg-white animate-pulse" />
      </div>
    );
  }

  if (error) {
    return (
      <div className="rounded-lg border border-red-200 bg-white p-6">
        <h2 className="text-base font-semibold text-slate-900">Workspace inspection unavailable</h2>
        <p className="mt-1 text-sm text-slate-600">{error}</p>
        <button
          type="button"
          onClick={onRetry}
          className="mt-4 inline-flex items-center gap-2 rounded-md bg-blue-600 px-4 py-2 text-sm font-medium text-white hover:bg-blue-700 transition-colors"
        >
          <RefreshCw className="h-4 w-4" />
          Retry Scan
        </button>
      </div>
    );
  }

  if (!summary) {
    return null;
  }

  const activeModuleName = version === 'v2' ? 'cvp-eventbus-v2' : 'cvp-eventbus';

  return (
    <div className="space-y-8">
      {/* Maven Module Table */}
      <section aria-labelledby="modules-heading">
        <div className="flex flex-wrap items-end justify-between gap-4 mb-3">
          <div>
            <h2 id="modules-heading" className="text-lg font-semibold text-slate-900">
              Maven Modules &amp; Schema Directories
            </h2>
            <p className="text-sm text-slate-600">
              Live inventory scanned from the repository root. Run{' '}
              <code className="text-xs text-slate-800">./mvnw clean test</code> locally with JDK 21 to compile root{' '}
              <code className="text-xs text-slate-800">./proto</code> classes and run Testcontainers.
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
                  {v === 'v2' ? 'Focus v2' : 'Focus v1'}
                </button>
              ))}
            </div>
            <span className="text-xs text-slate-500 font-mono tabular-nums whitespace-nowrap">
              {summary.modules.length} entries · {summary.files.length} files
            </span>
          </div>
        </div>

        <div className="overflow-x-auto rounded-lg border border-slate-200 bg-white">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="border-b border-slate-200 bg-slate-50 text-xs font-medium text-slate-600">
                <th className="py-2.5 px-4">Module</th>
                <th className="py-2.5 px-4">Role</th>
                <th className="py-2.5 px-4 text-right">Main Java</th>
                <th className="py-2.5 px-4 text-right">Tests</th>
                <th className="py-2.5 px-4 text-right">Protos</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100 text-sm">
              {summary.modules.map((mod) => {
                const isFocused = mod.name === activeModuleName;
                return (
                  <tr
                    key={mod.name}
                    onClick={() => setModuleFilter(mod.name)}
                    className={`cursor-pointer transition-colors ${
                      isFocused ? 'bg-blue-50/50 hover:bg-blue-50' : 'hover:bg-slate-50'
                    }`}
                  >
                    <td className="py-2.5 px-4 font-mono text-xs font-semibold text-slate-900 whitespace-nowrap">
                      {mod.name}
                      {isFocused && (
                        <span className="ml-2 font-sans text-[11px] font-medium text-blue-700">
                          Active ({version})
                        </span>
                      )}
                    </td>
                    <td className="py-2.5 px-4 text-xs text-slate-600">
                      {MODULE_DESCRIPTIONS[mod.name] ?? 'Platform library module'}
                    </td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums text-xs text-slate-800">
                      {mod.mainJavaCount}
                    </td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums text-xs text-slate-800">
                      {mod.testJavaCount}
                    </td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums text-xs text-slate-800">
                      {mod.protoCount}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>

      {/* Parsed Protobuf Schemas from root ./proto */}
      <section aria-labelledby="proto-heading">
        <div className="flex items-baseline justify-between gap-4 mb-3">
          <div>
            <h2 id="proto-heading" className="text-lg font-semibold text-slate-900">
              Parsed Protobuf Schemas (Root <code className="text-sm font-mono">./proto</code>)
            </h2>
            <p className="text-sm text-slate-600">
              Messages compiled at build time by <code className="text-xs text-slate-800">cvp-proto</code> from repository-root{' '}
              <code className="text-xs text-slate-800">./proto</code> and reused by{' '}
              <code className="text-xs text-slate-800">ProtobufEventSerializer</code>.
            </p>
          </div>
          <span className="text-xs text-slate-500 font-mono tabular-nums whitespace-nowrap">
            {summary.protoMessages.length} messages
          </span>
        </div>

        {summary.protoMessages.length === 0 ? (
          <div className="rounded-lg border border-slate-200 bg-white p-6 text-sm text-slate-600">
            No <code className="text-xs">.proto</code> files found under repository-root{' '}
            <code className="text-xs">./proto</code>.
          </div>
        ) : (
          <div className="grid grid-cols-1 lg:grid-cols-3 gap-4">
            {summary.protoMessages.map((msg) => (
              <div key={msg.fullName} className="rounded-lg border border-slate-200 bg-white p-4">
                <div className="flex items-baseline justify-between gap-2">
                  <h3 className="text-sm font-semibold text-slate-900 font-mono">{msg.name}</h3>
                  <span className="text-xs text-slate-500 font-mono tabular-nums">
                    {msg.fields.length} fields
                  </span>
                </div>
                <p
                  className="mt-1 text-xs text-slate-500 font-mono truncate"
                  title={`urn:protobuf:${msg.fullName} (${msg.sourceFile})`}
                >
                  {msg.sourceFile} · urn:protobuf:{msg.fullName}
                </p>
                <div className="mt-3 border-t border-slate-100 pt-2.5 space-y-1.5">
                  {msg.fields.map((field) => (
                    <div
                      key={`${msg.fullName}-${field.number}`}
                      className="flex items-center justify-between gap-2 text-xs font-mono"
                    >
                      <span className="text-slate-800 truncate">
                        {field.repeated ? 'repeated ' : ''}
                        <span className="text-blue-700">{field.type}</span> {field.name}
                      </span>
                      <span className="text-slate-400 tabular-nums shrink-0">= {field.number}</span>
                    </div>
                  ))}
                </div>
              </div>
            ))}
          </div>
        )}
      </section>

      {/* Live Source File Browser */}
      <section aria-labelledby="source-browser-heading">
        <div className="flex flex-wrap items-center justify-between gap-4 mb-3">
          <div>
            <h2 id="source-browser-heading" className="text-lg font-semibold text-slate-900">
              Source Contract Explorer
            </h2>
            <p className="text-sm text-slate-600">
              Inspect implemented Java 21 contracts, customizers, stream initializers, docs, and Testcontainers suites directly from disk.
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <div className="inline-flex flex-wrap items-center gap-1 rounded-lg bg-slate-100 p-1">
              {(['all', 'cvp-eventbus-v2', 'proto', 'cvp-proto', 'cvp-eventbus'] as const).map(
                (mod) => (
                  <button
                    key={mod}
                    type="button"
                    onClick={() => setModuleFilter(mod)}
                    className={`px-2.5 py-1 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
                      moduleFilter === mod
                        ? 'bg-white text-slate-900 shadow-xs'
                        : 'text-slate-600 hover:text-slate-900'
                    }`}
                  >
                    {mod === 'all' ? 'All' : mod}
                  </button>
                )
              )}
            </div>
            <div className="relative">
              <Search className="pointer-events-none absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-slate-400" />
              <input
                type="text"
                value={searchQuery}
                onChange={(e) => setSearchQuery(e.target.value)}
                placeholder="Filter files..."
                aria-label="Filter repository files"
                className="w-48 rounded-md border border-slate-200 bg-white py-1.5 pl-8 pr-3 text-xs text-slate-900 placeholder:text-slate-400 focus:border-blue-600 focus:outline-none"
              />
            </div>
          </div>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-12 rounded-lg border border-slate-200 bg-white overflow-hidden">
          <div className="lg:col-span-4 border-b lg:border-b-0 lg:border-r border-slate-200 max-h-[520px] overflow-y-auto divide-y divide-slate-100">
            {filteredFiles.length === 0 ? (
              <div className="p-6 text-xs text-slate-500">
                No files match &ldquo;{searchQuery}&rdquo;.
              </div>
            ) : (
              filteredFiles.map((file: WorkspaceFileItem) => {
                const isSelected = file.path === selectedFile;
                return (
                  <button
                    key={file.path}
                    type="button"
                    onClick={() => setSelectedFile(file.path)}
                    className={`w-full text-left px-3.5 py-2.5 transition-colors ${
                      isSelected ? 'bg-blue-50 text-blue-900' : 'hover:bg-slate-50 text-slate-800'
                    }`}
                  >
                    <div className="text-xs font-mono font-medium truncate">{file.name}</div>
                    <div className="mt-0.5 text-[11px] text-slate-500 font-mono truncate">
                      {file.module} · {file.category}
                    </div>
                  </button>
                );
              })
            )}
          </div>

          <div className="lg:col-span-8 flex flex-col max-h-[520px]">
            <div className="flex items-center justify-between gap-4 border-b border-slate-200 bg-slate-50 px-4 py-2.5">
              <span className="text-xs font-mono text-slate-700 truncate">{selectedFile}</span>
              <button
                type="button"
                onClick={handleCopyFile}
                disabled={!fileContent}
                className="inline-flex items-center gap-1.5 rounded-md border border-slate-200 bg-white px-2.5 py-1 text-xs font-medium text-slate-700 hover:bg-slate-100 disabled:opacity-50 transition-colors whitespace-nowrap shrink-0"
              >
                {copied ? (
                  <Check className="h-3.5 w-3.5 text-emerald-600" />
                ) : (
                  <Copy className="h-3.5 w-3.5" />
                )}
                {copied ? 'Copied' : 'Copy'}
              </button>
            </div>

            <div className="flex-1 overflow-auto p-4 bg-white">
              {fileLoading ? (
                <div className="space-y-2 animate-pulse">
                  <div className="h-3.5 w-2/3 rounded bg-slate-100" />
                  <div className="h-3.5 w-1/2 rounded bg-slate-100" />
                  <div className="h-3.5 w-5/6 rounded bg-slate-100" />
                </div>
              ) : fileError ? (
                <p className="text-xs text-red-600">{fileError}</p>
              ) : (
                <pre className="text-xs leading-relaxed text-slate-800 font-mono whitespace-pre">
                  {fileContent}
                </pre>
              )}
            </div>
          </div>
        </div>
      </section>
    </div>
  );
}
