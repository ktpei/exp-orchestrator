'use client';

import React, { useCallback, useEffect, useId, useState } from 'react';
import Link from 'next/link';

interface PluginCatalogItem {
  key: string;
  name: string;
  version: string;
  image: string;
  inputs: string[];
  outputs: string[];
  parameters: Record<string, unknown>;
  resources: { cpu: number; memoryMiB: number; gpuCount: number };
  processing?: { maxSessions?: number; overflow?: string; state?: string };
}

interface AppPluginEntry {
  plugin_key: string;
  image: string;
  status: string;
  container_id: string | null;
  parameters: Record<string, unknown>;
  is_active: boolean;
  is_shared: boolean;
  session_id?: string | null;
}

interface AppInstance {
  instance_id: string;
  template_name: string;
  template_version: string;
  owner_id: string;
  status: string;
  executor: string;
  workspace: string;
  session_id?: string | null;
  sharing_mode: string;
  containers: string[];
  plugins: Record<string, AppPluginEntry>;
  outputs: Record<string, { streamId?: string; workspace?: string; from?: string }>;
}

interface RuntimeContainer {
  container_id: string;
  plugin_key: string;
  executor: string;
  active_sessions: number;
  max_sessions: number;
  status: string;
}

interface AppEventItem {
  id: number;
  timestamp: string;
  level: string;
  event_type: string;
  message: string;
}

export default function AppsControlPage() {
  const formTitleId = useId();
  const [plugins, setPlugins] = useState<PluginCatalogItem[]>([]);
  const [apps, setApps] = useState<AppInstance[]>([]);
  const [containers, setContainers] = useState<RuntimeContainer[]>([]);
  const [eventsByApp, setEventsByApp] = useState<Record<string, AppEventItem[]>>({});
  const [logsByApp, setLogsByApp] = useState<Record<string, string[]>>({});
  const [paramDrafts, setParamDrafts] = useState<Record<string, string>>({});
  const [statusMessage, setStatusMessage] = useState<string>('');
  const [errorMessage, setErrorMessage] = useState<string>('');
  const [submitting, setSubmitting] = useState(false);

  // Launch form fields
  const [pluginKey, setPluginKey] = useState('numeric-scale@1.0.0');
  const [executor, setExecutor] = useState<'docker' | 'kubernetes' | 'noop'>('docker');
  const [sharingMode, setSharingMode] = useState<'dedicated' | 'shared' | 'hybrid'>('shared');
  const [sessionId, setSessionId] = useState('user-1');
  const [streamId, setStreamId] = useState('1234');
  const [factor, setFactor] = useState('2');

  const refreshAll = useCallback(async () => {
    try {
      const [pRes, aRes, cRes] = await Promise.all([
        fetch('/api/controller/plugins'),
        fetch('/api/controller/apps'),
        fetch('/api/controller/containers'),
      ]);
      if (pRes.ok) {
        const pData = await pRes.json();
        setPlugins(pData);
      }
      if (aRes.ok) {
        const aData: AppInstance[] = await aRes.json();
        setApps(aData);
        const drafts: Record<string, string> = {};
        for (const inst of aData) {
          for (const [alias, p] of Object.entries(inst.plugins)) {
            const key = `${inst.instance_id}:${alias}`;
            if (p.parameters && 'factor' in p.parameters) {
              drafts[key] = String(p.parameters.factor);
            }
          }
        }
        setParamDrafts((prev) => ({ ...drafts, ...prev }));
      }
      if (cRes.ok) {
        setContainers(await cRes.json());
      }
    } catch (err) {
      setErrorMessage(err instanceof Error ? err.message : 'Failed to load controller state');
    }
  }, []);

  useEffect(() => {
    void refreshAll();
  }, [refreshAll]);

  const handleLaunch = async (e: React.FormEvent) => {
    e.preventDefault();
    setSubmitting(true);
    setErrorMessage('');
    setStatusMessage('');

    const parsedFactor = Number(factor);
    const body = {
      executor,
      sharing_mode: sharingMode,
      session_id: sessionId.trim() || undefined,
      template: {
        apiVersion: 'corelink.plugins/v1alpha1',
        kind: 'AppTemplate',
        name: 'ui-scale-app',
        version: '1.0.0',
        inputs: {
          sensor: {
            schema: 'corelink.example.numeric-reading/1',
            encoding: 'application/json',
            required: true,
          },
        },
        plugins: {
          scaler: {
            plugin: pluginKey,
            parameters: Number.isNaN(parsedFactor) ? {} : { factor: parsedFactor },
            shared: sharingMode !== 'dedicated',
          },
        },
        connections: [{ from: 'inputs.sensor', to: 'scaler.reading' }],
        outputs: { result: { from: 'scaler.scaled' } },
      },
      bindings: {
        apiVersion: 'corelink.plugins/v1alpha1',
        kind: 'AppBindings',
        server: 'local-nats',
        sessionId: sessionId.trim() || undefined,
        inputs: {
          sensor: {
            workspace: `ws-${sessionId.trim() || 'default'}`,
            streamId: streamId.trim() || '1234',
          },
        },
      },
    };

    try {
      const res = await fetch('/api/controller/apps/run', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      const data = await res.json();
      if (!res.ok) {
        setErrorMessage(
          typeof data.detail === 'string' ? data.detail : JSON.stringify(data.detail),
        );
      } else {
        setStatusMessage(`Launched instance ${data.instance_id} (${data.status})`);
        await refreshAll();
      }
    } catch (err) {
      setErrorMessage(err instanceof Error ? err.message : 'Launch request failed');
    } finally {
      setSubmitting(false);
    }
  };

  const handleUpdateFactor = async (e: React.FormEvent, instanceId: string, alias: string) => {
    e.preventDefault();
    const key = `${instanceId}:${alias}`;
    const value = Number(paramDrafts[key] ?? '2');
    if (Number.isNaN(value)) {
      setErrorMessage('Factor must be numeric.');
      return;
    }
    setErrorMessage('');
    const res = await fetch(`/api/controller/apps/${instanceId}/plugins/${alias}/parameters`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ parameters: { factor: value } }),
    });
    const data = await res.json();
    if (!res.ok) {
      setErrorMessage(JSON.stringify(data.detail));
      return;
    }
    setStatusMessage(`Updated ${alias} on ${instanceId} to factor=${value}`);
    await refreshAll();
  };

  const handleToggleBypass = async (instanceId: string, alias: string, nextActive: boolean) => {
    setErrorMessage('');
    const res = await fetch(`/api/controller/apps/${instanceId}/plugins/${alias}/toggle`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ is_active: nextActive }),
    });
    const data = await res.json();
    if (!res.ok) {
      setErrorMessage(JSON.stringify(data.detail));
      return;
    }
    setStatusMessage(`Plugin ${alias} on ${instanceId} is now ${data.state}`);
    await refreshAll();
  };

  const handleStopOrDelete = async (instanceId: string, action: 'stop' | 'delete') => {
    setErrorMessage('');
    const res = await fetch(
      action === 'stop' ? `/api/controller/apps/${instanceId}/stop` : `/api/controller/apps/${instanceId}`,
      { method: action === 'stop' ? 'POST' : 'DELETE' },
    );
    const data = await res.json();
    if (!res.ok) {
      setErrorMessage(JSON.stringify(data.detail));
      return;
    }
    setStatusMessage(data.message || `${action} succeeded`);
    await refreshAll();
  };

  const loadDiagnostics = async (instanceId: string) => {
    const [evRes, logRes] = await Promise.all([
      fetch(`/api/controller/apps/${instanceId}/events`),
      fetch(`/api/controller/apps/${instanceId}/logs`),
    ]);
    if (evRes.ok) {
      const evData = await evRes.json();
      setEventsByApp((prev) => ({ ...prev, [instanceId]: evData.events || [] }));
    }
    if (logRes.ok) {
      const logData = await logRes.json();
      setLogsByApp((prev) => ({ ...prev, [instanceId]: logData.logs || [] }));
    }
  };

  return (
    <main className="mx-auto max-w-5xl px-6 py-8 text-slate-900 dark:text-slate-100">
      <header className="mb-8 flex flex-wrap items-center justify-between gap-4 border-b border-slate-200 pb-4 dark:border-slate-800">
        <div>
          <h1 className="text-2xl font-bold tracking-tight">Corelink Apps Control Plane</h1>
          <p className="mt-1 text-sm text-slate-600 dark:text-slate-400">
            Launch containerized plugins, tune live parameters, toggle bypass mode, and inspect shared container pools.
          </p>
        </div>
        <div className="flex items-center gap-3">
          <Link
            href="/create"
            className="rounded-md border border-slate-300 px-3 py-2 text-sm font-medium hover:bg-slate-100 focus-visible:outline focus-visible:outline-2 focus-visible:outline-blue-600 dark:border-slate-700 dark:hover:bg-slate-800"
          >
            Pipeline Canvas
          </Link>
          <button
            type="button"
            onClick={() => void refreshAll()}
            className="rounded-md bg-slate-900 px-3 py-2 text-sm font-medium text-white hover:bg-slate-700 focus-visible:outline focus-visible:outline-2 focus-visible:outline-blue-600 dark:bg-slate-100 dark:text-slate-900"
          >
            Refresh
          </button>
        </div>
      </header>

      <div aria-live="polite" role="status" className="mb-6 space-y-2">
        {statusMessage && (
          <p className="rounded-md border border-emerald-300 bg-emerald-50 px-4 py-2 text-sm text-emerald-900 dark:border-emerald-800 dark:bg-emerald-950 dark:text-emerald-200">
            {statusMessage}
          </p>
        )}
        {errorMessage && (
          <p className="rounded-md border border-rose-300 bg-rose-50 px-4 py-2 text-sm text-rose-900 dark:border-rose-800 dark:bg-rose-950 dark:text-rose-200">
            {errorMessage}
          </p>
        )}
      </div>

      <section className="mb-10 rounded-lg border border-slate-200 p-6 dark:border-slate-800">
        <h2 id={formTitleId} className="mb-4 text-lg font-semibold">
          Launch App Instance
        </h2>
        <form aria-labelledby={formTitleId} onSubmit={handleLaunch} className="space-y-4">
          <div className="flex flex-col gap-1">
            <label htmlFor="plugin-select" className="text-sm font-medium">
              Plugin <span aria-hidden="true">*</span>
            </label>
            <select
              id="plugin-select"
              name="plugin_key"
              value={pluginKey}
              onChange={(e) => setPluginKey(e.target.value)}
              required
              className="min-h-11 rounded-md border border-slate-400 bg-transparent px-3 py-2 text-base focus-visible:outline focus-visible:outline-2 focus-visible:outline-blue-600"
            >
              {plugins.map((p) => (
                <option key={p.key} value={p.key}>
                  {p.key} ({p.image})
                </option>
              ))}
              {plugins.length === 0 && (
                <option value="numeric-scale@1.0.0">numeric-scale@1.0.0</option>
              )}
            </select>
          </div>

          <fieldset className="space-y-2">
            <legend className="text-sm font-medium">Executor Backend</legend>
            <div className="flex flex-wrap gap-6">
              {(['docker', 'kubernetes', 'noop'] as const).map((ex) => (
                <label key={ex} className="flex cursor-pointer items-center gap-2 text-sm">
                  <input
                    type="radio"
                    name="executor"
                    value={ex}
                    checked={executor === ex}
                    onChange={() => setExecutor(ex)}
                    className="h-4 w-4 accent-blue-600"
                  />
                  <span>{ex}</span>
                </label>
              ))}
            </div>
          </fieldset>

          <fieldset className="space-y-2">
            <legend className="text-sm font-medium">Sharing Mode</legend>
            <div className="flex flex-wrap gap-6">
              {(['dedicated', 'shared', 'hybrid'] as const).map((mode) => (
                <label key={mode} className="flex cursor-pointer items-center gap-2 text-sm">
                  <input
                    type="radio"
                    name="sharing_mode"
                    value={mode}
                    checked={sharingMode === mode}
                    onChange={() => setSharingMode(mode)}
                    className="h-4 w-4 accent-blue-600"
                  />
                  <span>{mode}</span>
                </label>
              ))}
            </div>
          </fieldset>

          <div className="flex flex-col gap-1">
            <label htmlFor="session-id-input" className="text-sm font-medium">
              Session ID
            </label>
            <input
              id="session-id-input"
              name="session_id"
              type="text"
              value={sessionId}
              onChange={(e) => setSessionId(e.target.value)}
              autoCorrect="off"
              autoCapitalize="none"
              spellCheck={false}
              className="min-h-11 rounded-md border border-slate-400 bg-transparent px-3 py-2 text-base focus-visible:outline focus-visible:outline-2 focus-visible:outline-blue-600"
            />
          </div>

          <div className="flex flex-col gap-1">
            <label htmlFor="stream-id-input" className="text-sm font-medium">
              Input Stream ID
            </label>
            <input
              id="stream-id-input"
              name="stream_id"
              type="text"
              value={streamId}
              onChange={(e) => setStreamId(e.target.value)}
              autoCorrect="off"
              autoCapitalize="none"
              spellCheck={false}
              className="min-h-11 rounded-md border border-slate-400 bg-transparent px-3 py-2 text-base focus-visible:outline focus-visible:outline-2 focus-visible:outline-blue-600"
            />
          </div>

          <div className="flex flex-col gap-1">
            <label htmlFor="factor-input" className="text-sm font-medium">
              Initial Factor
            </label>
            <input
              id="factor-input"
              name="factor"
              type="text"
              inputMode="decimal"
              value={factor}
              onChange={(e) => setFactor(e.target.value)}
              className="min-h-11 rounded-md border border-slate-400 bg-transparent px-3 py-2 text-base focus-visible:outline focus-visible:outline-2 focus-visible:outline-blue-600"
            />
          </div>

          <button
            type="submit"
            disabled={submitting}
            className="min-h-11 rounded-md bg-blue-600 px-5 py-2.5 text-sm font-semibold text-white hover:bg-blue-700 disabled:opacity-50 focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-600"
          >
            {submitting ? 'Launching…' : 'Launch Instance'}
          </button>
        </form>
      </section>

      <section className="mb-10 space-y-4">
        <h2 className="text-lg font-semibold">Running App Instances ({apps.length})</h2>
        {apps.length === 0 ? (
          <p className="text-sm text-slate-500">No app instances registered yet.</p>
        ) : (
          apps.map((inst) => (
            <article
              key={inst.instance_id}
              className="rounded-lg border border-slate-200 p-5 dark:border-slate-800"
            >
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div>
                  <h3 className="font-mono text-base font-semibold">
                    {inst.instance_id} · {inst.template_name}
                  </h3>
                  <p className="text-xs text-slate-500">
                    Status: <strong>{inst.status.toUpperCase()}</strong> · Executor: {inst.executor} ·
                    Session: {inst.session_id || '-'} · Mode: {inst.sharing_mode} · Owner: {inst.owner_id}
                  </p>
                </div>
                <div className="flex flex-wrap gap-2">
                  <button
                    type="button"
                    onClick={() => void loadDiagnostics(inst.instance_id)}
                    className="rounded border border-slate-300 px-3 py-1.5 text-xs font-medium hover:bg-slate-100 dark:border-slate-700 dark:hover:bg-slate-800"
                  >
                    Inspect Logs & Events
                  </button>
                  <button
                    type="button"
                    onClick={() => void handleStopOrDelete(inst.instance_id, 'stop')}
                    className="rounded border border-amber-500 px-3 py-1.5 text-xs font-medium text-amber-700 hover:bg-amber-50 dark:text-amber-300"
                  >
                    Stop
                  </button>
                  <button
                    type="button"
                    onClick={() => void handleStopOrDelete(inst.instance_id, 'delete')}
                    className="rounded border border-rose-500 px-3 py-1.5 text-xs font-medium text-rose-700 hover:bg-rose-50 dark:text-rose-300"
                  >
                    Delete
                  </button>
                </div>
              </div>

              <div className="mt-4 space-y-3">
                {Object.entries(inst.plugins).map(([alias, p]) => {
                  const key = `${inst.instance_id}:${alias}`;
                  const switchId = `switch-${inst.instance_id}-${alias}`;
                  const paramInputId = `param-${inst.instance_id}-${alias}`;
                  return (
                    <div
                      key={alias}
                      className="flex flex-wrap items-center justify-between gap-4 rounded-md bg-slate-50 p-3 dark:bg-slate-900"
                    >
                      <div className="text-sm">
                        <span className="font-semibold">{alias}</span>{' '}
                        <span className="font-mono text-xs text-slate-500">({p.plugin_key})</span>
                        <div className="text-xs text-slate-500">
                          Container: {p.container_id ? p.container_id.slice(0, 12) : 'none'} ·{' '}
                          {p.is_shared ? 'Shared' : 'Dedicated'} · {p.is_active ? 'Active' : 'Bypassed'}
                        </div>
                      </div>

                      <div className="flex flex-wrap items-center gap-4">
                        <label htmlFor={switchId} className="flex cursor-pointer items-center gap-2 text-sm">
                          <input
                            id={switchId}
                            type="checkbox"
                            role="switch"
                            aria-checked={p.is_active}
                            checked={p.is_active}
                            onChange={(e) =>
                              void handleToggleBypass(inst.instance_id, alias, e.target.checked)
                            }
                            {...({ switch: '' } as Record<string, string>)}
                            className="h-5 w-5 accent-blue-600 focus-visible:outline focus-visible:outline-2 focus-visible:outline-blue-600"
                          />
                          <span>Active</span>
                        </label>

                        <form
                          onSubmit={(e) => void handleUpdateFactor(e, inst.instance_id, alias)}
                          className="flex items-center gap-2"
                        >
                          <label htmlFor={paramInputId} className="text-xs font-medium">
                            Factor
                          </label>
                          <input
                            id={paramInputId}
                            type="text"
                            inputMode="decimal"
                            value={paramDrafts[key] ?? ''}
                            onChange={(e) =>
                              setParamDrafts((prev) => ({ ...prev, [key]: e.target.value }))
                            }
                            className="w-20 rounded border border-slate-400 bg-transparent px-2 py-1 text-sm focus-visible:outline focus-visible:outline-2 focus-visible:outline-blue-600"
                          />
                          <button
                            type="submit"
                            className="rounded bg-slate-800 px-3 py-1 text-xs font-medium text-white hover:bg-slate-700 dark:bg-slate-200 dark:text-slate-900"
                          >
                            Apply
                          </button>
                        </form>
                      </div>
                    </div>
                  );
                })}
              </div>

              {(eventsByApp[inst.instance_id] || logsByApp[inst.instance_id]) && (
                <div className="mt-4 grid gap-3 md:grid-cols-2">
                  <div className="rounded border border-slate-200 p-3 text-xs dark:border-slate-700">
                    <h4 className="mb-1 font-semibold">Audit Events</h4>
                    <ul className="max-h-40 space-y-1 overflow-auto font-mono">
                      {(eventsByApp[inst.instance_id] || []).map((ev) => (
                        <li key={ev.id}>
                          [{ev.event_type}] {ev.message}
                        </li>
                      ))}
                    </ul>
                  </div>
                  <div className="rounded border border-slate-200 p-3 text-xs dark:border-slate-700">
                    <h4 className="mb-1 font-semibold">Container Logs</h4>
                    <pre className="max-h-40 overflow-auto font-mono whitespace-pre-wrap">
                      {(logsByApp[inst.instance_id] || []).join('\n') || '(no logs)'}
                    </pre>
                  </div>
                </div>
              )}
            </article>
          ))
        )}
      </section>

      <section className="rounded-lg border border-slate-200 p-5 dark:border-slate-800">
        <h2 className="mb-3 text-lg font-semibold">Runtime Containers Pool</h2>
        {containers.length === 0 ? (
          <p className="text-sm text-slate-500">No runtime containers recorded.</p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead>
                <tr className="border-b border-slate-200 dark:border-slate-800">
                  <th className="py-2 pr-4">Container</th>
                  <th className="py-2 pr-4">Plugin</th>
                  <th className="py-2 pr-4">Executor</th>
                  <th className="py-2 pr-4">Sessions</th>
                  <th className="py-2">Status</th>
                </tr>
              </thead>
              <tbody>
                {containers.map((c) => (
                  <tr key={c.container_id} className="border-b border-slate-100 dark:border-slate-900">
                    <td className="py-2 pr-4 font-mono text-xs">{c.container_id.slice(0, 14)}</td>
                    <td className="py-2 pr-4">{c.plugin_key}</td>
                    <td className="py-2 pr-4">{c.executor}</td>
                    <td className="py-2 pr-4">
                      {c.active_sessions}/{c.max_sessions}
                    </td>
                    <td className="py-2">{c.status}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </main>
  );
}
