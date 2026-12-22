import { useMemo, useState } from 'react';
import { Search, X } from 'lucide-react';
import {
  CONFIG_OPTIONS_CATALOG,
  CONFIG_SCOPE_LABELS,
  filterConfigOptions,
  type ConfigScope,
} from '../lib/integrationGuideData';

const SCOPES: ConfigScope[] = [
  'all',
  'yaml',
  'handler',
  'consumer-customizer',
  'stream-customizer',
];

export function ConfigOptionsReference() {
  const [scope, setScope] = useState<ConfigScope>('all');
  const [query, setQuery] = useState<string>('');

  const filtered = useMemo(() => filterConfigOptions(scope, query), [scope, query]);

  return (
    <section aria-labelledby="config-options-heading" className="space-y-4">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <h3 id="config-options-heading" className="text-base font-semibold text-slate-900">
            Configuration Options Reference
          </h3>
          <p className="text-sm text-slate-600 mt-0.5">
            Every property in <code className="text-xs text-slate-800">application.yaml</code>, method on{' '}
            <code className="text-xs text-slate-800">CvpEventHandler</code>, and builder option on NATS consumer &amp; stream customizers.
          </p>
        </div>
        <span className="text-xs text-slate-500 font-mono tabular-nums whitespace-nowrap">
          Showing {filtered.length} of {CONFIG_OPTIONS_CATALOG.length} options
        </span>
      </div>

      {/* Filter Toolbar */}
      <div className="flex flex-col md:flex-row md:items-center justify-between gap-3">
        <div
          role="group"
          aria-label="Configuration scope filter"
          className="inline-flex flex-wrap items-center gap-1 rounded-lg bg-slate-100 p-1"
        >
          {SCOPES.map((s) => (
            <button
              key={s}
              type="button"
              onClick={() => setScope(s)}
              className={`px-3 py-1.5 text-xs font-medium rounded-md transition-colors whitespace-nowrap shrink-0 ${
                scope === s
                  ? 'bg-white text-slate-900 shadow-xs'
                  : 'text-slate-600 hover:text-slate-900'
              }`}
            >
              {CONFIG_SCOPE_LABELS[s]}
            </button>
          ))}
        </div>

        <div className="relative w-full md:w-72">
          <label htmlFor="config-search" className="sr-only">
            Filter configuration options
          </label>
          <Search
            className="pointer-events-none absolute left-3 top-1/2 -translate-y-1/2 h-3.5 w-3.5 text-slate-400"
            aria-hidden="true"
          />
          <input
            id="config-search"
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="Search key, method, default..."
            className="w-full rounded-md border border-slate-200 bg-white pl-8 pr-8 py-1.5 text-xs text-slate-900 placeholder:text-slate-400 focus:border-blue-600 focus:outline-none"
          />
          {query && (
            <button
              type="button"
              onClick={() => setQuery('')}
              aria-label="Clear configuration search"
              className="absolute right-2 top-1/2 -translate-y-1/2 p-0.5 text-slate-400 hover:text-slate-700"
            >
              <X className="h-3.5 w-3.5" />
            </button>
          )}
        </div>
      </div>

      {/* Results Table */}
      {filtered.length === 0 ? (
        <div className="rounded-lg border border-slate-200 bg-white px-6 py-10 text-center space-y-2">
          <p className="text-sm font-medium text-slate-900">
            No configuration options match &ldquo;{query}&rdquo;
          </p>
          <p className="text-xs text-slate-500">
            Try searching for a property prefix like <code className="text-slate-700">ack-wait</code>,{' '}
            <code className="text-slate-700">maxDeliver</code>, or{' '}
            <code className="text-slate-700">idempotency</code>.
          </p>
          <div className="pt-2">
            <button
              type="button"
              onClick={() => {
                setScope('all');
                setQuery('');
              }}
              className="inline-flex items-center rounded-md border border-slate-200 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-50 transition-colors"
            >
              Reset filters
            </button>
          </div>
        </div>
      ) : (
        <div className="rounded-lg border border-slate-200 bg-white overflow-x-auto">
          <table className="w-full text-left border-collapse min-w-[780px]">
            <thead>
              <tr className="border-b border-slate-200 bg-slate-50 text-xs font-semibold text-slate-700">
                <th className="py-2.5 px-4 w-[31%]">Option / Method</th>
                <th className="py-2.5 px-4 w-[18%]">Type &amp; Default</th>
                <th className="py-2.5 px-4 w-[17%]">Validation</th>
                <th className="py-2.5 px-4 w-[34%]">Description &amp; Guidance</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100 text-xs">
              {filtered.map((item) => (
                <tr key={item.id} className="hover:bg-slate-50/70 align-top">
                  <td className="py-3 px-4">
                    <div className="font-mono font-medium text-slate-900 break-words">
                      {item.name}
                    </div>
                    <div className="mt-1 text-[11px] text-slate-500">
                      {CONFIG_SCOPE_LABELS[item.scope]}
                      <span aria-hidden="true"> · </span>
                      {item.group}
                    </div>
                  </td>
                  <td className="py-3 px-4 font-mono text-[11px]">
                    <div className="text-slate-800">{item.type}</div>
                    <div className="mt-1 text-slate-500 tabular-nums">
                      Default: <span className="text-slate-700">{item.defaultValue}</span>
                    </div>
                  </td>
                  <td className="py-3 px-4 text-slate-600 leading-relaxed">
                    {item.validation}
                  </td>
                  <td className="py-3 px-4 text-slate-700 leading-relaxed">
                    <p>{item.description}</p>
                    {item.productionTip && (
                      <p className="mt-1.5 text-[11px] text-blue-700">
                        Production note: {item.productionTip}
                      </p>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
