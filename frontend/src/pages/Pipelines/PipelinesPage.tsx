import { useCallback, useEffect, useState } from 'react';
import { Play } from 'lucide-react';
import {
  Card,
  Drawer,
  EmptyState,
  ErrorState,
  LoadingState,
  OriginBadge,
  StatusBadge,
} from '../../components/ui/primitives';
import { apiClient } from '../../services/api';
import type {
  PipelineRunDetailResponse,
  PipelineRunListItem,
  PipelineRunTriggerResponse,
} from '../../types/api';
import { formatInteger, formatTimestamp } from '../../utils/format';

const PIPELINE_OPTIONS = [
  {
    id: 'finvault_batch_pipeline',
    label: 'Synthetic Banking Batch (finvault_batch_pipeline)',
    origin: 'SYNTHETIC_DEMO',
  },
  {
    id: 'finvault_sec_edgar_pipeline',
    label: 'SEC EDGAR XBRL Filings (finvault_sec_edgar_pipeline)',
    origin: 'REAL_PUBLIC',
  },
  {
    id: 'finvault_fdic_pipeline',
    label: 'FDIC BankFind Call Reports (finvault_fdic_pipeline)',
    origin: 'REAL_PUBLIC',
  },
  {
    id: 'finvault_cfpb_pipeline',
    label: 'CFPB Consumer Complaints (finvault_cfpb_pipeline)',
    origin: 'REAL_PUBLIC',
  },
] as const;

export function PipelinesPage() {
  const [runs, setRuns] = useState<PipelineRunListItem[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const [selectedRunId, setSelectedRunId] = useState<string | null>(null);
  const [detail, setDetail] = useState<PipelineRunDetailResponse | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState<string | null>(null);

  const [showTrigger, setShowTrigger] = useState(false);
  const [selectedPipeline, setSelectedPipeline] = useState<string>('finvault_batch_pipeline');
  const [profile, setProfile] = useState<'small' | 'dev' | 'benchmark'>('dev');
  const [incremental, setIncremental] = useState(false);
  const [fullRefresh, setFullRefresh] = useState(false);
  const [triggerBusy, setTriggerBusy] = useState(false);
  const [triggerOutcome, setTriggerOutcome] = useState<{ type: 'success' | 'error'; message: string } | null>(null);

  const loadRuns = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const items = await apiClient.listPipelines({ limit: 50 });
      setRuns(items);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to fetch pipeline runs.');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadRuns();
  }, [loadRuns]);

  const inspectRun = async (runId: string) => {
    setSelectedRunId(runId);
    setDetail(null);
    setDetailError(null);
    setDetailLoading(true);
    try {
      const res = await apiClient.getPipelineDetail(runId);
      setDetail(res);
    } catch (err) {
      setDetailError(err instanceof Error ? err.message : 'Failed to load run details.');
    } finally {
      setDetailLoading(false);
    }
  };

  const handleRunTrigger = async () => {
    setTriggerBusy(true);
    setTriggerOutcome(null);
    try {
      const res: PipelineRunTriggerResponse = await apiClient.triggerPipeline(
        {
          dataset_profile: profile,
          incremental,
          full_refresh_gold: fullRefresh,
        },
        selectedPipeline
      );
      setTriggerOutcome({
        type: 'success',
        message: `Run ${res.run_id} finished with status ${res.status} in ${res.elapsed_seconds.toFixed(2)}s (${formatInteger(res.rows_accepted)} accepted / ${formatInteger(res.rows_rejected)} quarantined).`,
      });
      setShowTrigger(false);
      await loadRuns();
    } catch (err) {
      setTriggerOutcome({
        type: 'error',
        message: err instanceof Error ? err.message : 'Pipeline execution failed.',
      });
    } finally {
      setTriggerBusy(false);
    }
  };

  return (
    <div className="space-y-6">
      <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="text-xl font-semibold text-slate-900">Pipelines &amp; Orchestration</h1>
          <p className="mt-1 text-sm text-slate-500">
            Inspect end-to-end public API and synthetic batch DAG runs, stage durations, logs, and batch reconciliation.
          </p>
        </div>

        <button
          type="button"
          onClick={() => {
            setShowTrigger((v) => !v);
            setTriggerOutcome(null);
          }}
          className="inline-flex items-center gap-1.5 rounded-md bg-blue-600 px-3.5 py-2 text-sm font-medium text-white hover:bg-blue-700"
        >
          <Play className="h-4 w-4" />
          Run Pipeline
        </button>
      </div>

      {triggerOutcome && (
        <div
          role="status"
          className={`rounded-md border px-4 py-3 text-sm ${
            triggerOutcome.type === 'success'
              ? 'border-emerald-200 bg-emerald-50 text-emerald-900'
              : 'border-rose-200 bg-rose-50 text-rose-900'
          }`}
        >
          {triggerOutcome.message}
        </div>
      )}

      {showTrigger && (
        <Card className="p-5">
          <h2 className="text-sm font-semibold text-slate-900">Trigger Controlled Pipeline Run</h2>
          <p className="mt-1 text-xs text-slate-500">
            Execute an allowlisted real public API pipeline (SEC EDGAR, FDIC, CFPB) or synthetic banking batch DAG.
          </p>
          <div className="mt-4 grid grid-cols-1 gap-4 sm:grid-cols-4">
            <label className="block text-xs font-medium text-slate-700">
              Pipeline DAG
              <select
                aria-label="Pipeline DAG"
                value={selectedPipeline}
                onChange={(e) => setSelectedPipeline(e.target.value)}
                className="mt-1 block w-full rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800"
              >
                {PIPELINE_OPTIONS.map((opt) => (
                  <option key={opt.id} value={opt.id}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </label>

            {selectedPipeline === 'finvault_batch_pipeline' && (
              <label className="block text-xs font-medium text-slate-700">
                Dataset Profile
                <select
                  value={profile}
                  onChange={(e) => setProfile(e.target.value as 'small' | 'dev' | 'benchmark')}
                  className="mt-1 block w-full rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800"
                >
                  <option value="small">small</option>
                  <option value="dev">dev</option>
                  <option value="benchmark">benchmark</option>
                </select>
              </label>
            )}

            <label className="flex items-center gap-2 pt-5 text-xs font-medium text-slate-700">
              <input
                type="checkbox"
                checked={incremental}
                onChange={(e) => setIncremental(e.target.checked)}
                className="rounded border-slate-300"
              />
              Incremental Watermark Mode
            </label>
            <label className="flex items-center gap-2 pt-5 text-xs font-medium text-slate-700">
              <input
                type="checkbox"
                checked={fullRefresh}
                onChange={(e) => setFullRefresh(e.target.checked)}
                className="rounded border-slate-300"
              />
              dbt Full Refresh Gold
            </label>
          </div>
          <div className="mt-4 flex justify-end gap-2">
            <button
              type="button"
              onClick={() => setShowTrigger(false)}
              className="rounded-md border border-slate-300 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-50"
            >
              Cancel
            </button>
            <button
              type="button"
              disabled={triggerBusy}
              onClick={() => void handleRunTrigger()}
              className="rounded-md bg-blue-600 px-3.5 py-1.5 text-xs font-medium text-white hover:bg-blue-700 disabled:opacity-60"
            >
              {triggerBusy ? 'Running Pipeline...' : 'Confirm & Execute'}
            </button>
          </div>
        </Card>
      )}

      {loading && <LoadingState label="Loading pipeline runs..." />}
      {!loading && error && <ErrorState message={error} onRetry={() => void loadRuns()} />}
      {!loading && !error && runs.length === 0 && (
        <EmptyState
          title="No Pipeline Runs Found"
          description="Run a FinVault public or synthetic batch pipeline to inspect task logs and batch outcomes."
        />
      )}
      {!loading && !error && runs.length > 0 && (
        <Card className="overflow-hidden">
          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead className="border-b border-slate-200 bg-slate-50 text-xs text-slate-600">
                <tr>
                  <th className="px-4 py-3 font-medium">Pipeline / DAG</th>
                  <th className="px-4 py-3 font-medium">Origin</th>
                  <th className="px-4 py-3 font-medium">Run ID</th>
                  <th className="px-4 py-3 font-medium">Start Time</th>
                  <th className="px-4 py-3 font-medium">Duration</th>
                  <th className="px-4 py-3 font-medium">Status</th>
                  <th className="px-4 py-3 text-right font-medium">Rows Processed</th>
                  <th className="px-4 py-3 text-right font-medium">Actions</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {runs.map((run) => (
                  <tr key={run.run_id} className="hover:bg-slate-50">
                    <td className="px-4 py-3 font-medium text-slate-800">
                      {run.dag_id}
                      {run.is_incremental && (
                        <span className="ml-2 rounded bg-slate-100 px-1.5 py-0.5 text-[10px] font-medium text-slate-600">
                          INC
                        </span>
                      )}
                    </td>
                    <td className="px-4 py-3">
                      <OriginBadge origin={run.data_origin} />
                    </td>
                    <td className="px-4 py-3 font-mono text-xs text-slate-700">{run.run_id}</td>
                    <td className="px-4 py-3 text-xs text-slate-600">{formatTimestamp(run.started_at)}</td>
                    <td className="px-4 py-3 text-xs text-slate-600">
                      {run.duration_seconds !== null ? `${run.duration_seconds.toFixed(2)}s` : '—'}
                    </td>
                    <td className="px-4 py-3">
                      <StatusBadge status={run.status} />
                    </td>
                    <td className="px-4 py-3 text-right text-xs text-slate-700">
                      {formatInteger(run.rows_accepted)} / {formatInteger(run.rows_received)}
                      {(run.rows_inserted ?? 0) > 0 && (
                        <span className="ml-1.5 text-[11px] text-slate-500">
                          (+{formatInteger(run.rows_inserted ?? 0)} ins / {formatInteger(run.rows_updated ?? 0)} upd)
                        </span>
                      )}
                    </td>
                    <td className="px-4 py-3 text-right">
                      <button
                        type="button"
                        onClick={() => void inspectRun(run.run_id)}
                        className="text-xs font-medium text-blue-600 hover:text-blue-800"
                      >
                        Inspect Logs
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Card>
      )}

      <Drawer
        open={selectedRunId !== null}
        title={selectedRunId ? `Pipeline Run: ${selectedRunId}` : 'Pipeline Run'}
        subtitle={detail ? `${detail.run.dag_id} · Status: ${detail.run.status}` : undefined}
        onClose={() => setSelectedRunId(null)}
      >
        {detailLoading && <LoadingState label="Loading stage logs..." />}
        {detailError && <ErrorState message={detailError} />}
        {detail && (
          <div className="space-y-6">
            {detail.run.error_summary && (
              <div className="rounded-md border border-rose-200 bg-rose-50 p-3 text-xs text-rose-800">
                <p className="font-semibold">Error Summary</p>
                <p className="mt-1 whitespace-pre-wrap font-mono">{detail.run.error_summary}</p>
              </div>
            )}

            <div>
              <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-500">Task Stages</h3>
              <div className="mt-2 space-y-2.5">
                {detail.tasks.map((t) => (
                  <div key={t.task_run_id} className="rounded-md border border-slate-200 p-3">
                    <div className="flex items-center justify-between gap-2">
                      <span className="font-mono text-xs font-semibold text-slate-800">
                        {t.task_id} (attempt {t.attempt})
                      </span>
                      <div className="flex items-center gap-2">
                        <span className="text-xs text-slate-500">
                          {t.duration_seconds !== null ? `${t.duration_seconds.toFixed(2)}s` : ''}
                        </span>
                        <StatusBadge status={t.status} />
                      </div>
                    </div>
                    {t.log_output && (
                      <pre className="mt-2 max-h-40 overflow-auto rounded bg-slate-900 p-2.5 text-[11px] text-slate-100">
                        {t.log_output}
                      </pre>
                    )}
                  </div>
                ))}
              </div>
            </div>

            {detail.batches.length > 0 && (
              <div>
                <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-500">Ingestion Batches</h3>
                <div className="mt-2 overflow-x-auto rounded border border-slate-200">
                  <table className="w-full text-left text-xs">
                    <thead className="bg-slate-50 text-slate-600">
                      <tr>
                        <th className="px-3 py-2">Source</th>
                        <th className="px-3 py-2">Origin</th>
                        <th className="px-3 py-2">Status</th>
                        <th className="px-3 py-2 text-right">Fetched</th>
                        <th className="px-3 py-2 text-right">Accepted</th>
                        <th className="px-3 py-2 text-right">Inserted / Updated</th>
                        <th className="px-3 py-2 text-right">Rejected</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-100">
                      {detail.batches.map((b) => (
                        <tr key={b.batch_id}>
                          <td className="px-3 py-2 font-medium text-slate-800">{b.source_name}</td>
                          <td className="px-3 py-2">
                            <OriginBadge origin={b.data_origin} />
                          </td>
                          <td className="px-3 py-2">
                            <StatusBadge status={b.status} />
                          </td>
                          <td className="px-3 py-2 text-right">{formatInteger(b.rows_fetched ?? b.rows_received)}</td>
                          <td className="px-3 py-2 text-right">{formatInteger(b.rows_accepted)}</td>
                          <td className="px-3 py-2 text-right">
                            {formatInteger(b.rows_inserted ?? 0)} / {formatInteger(b.rows_updated ?? 0)}
                          </td>
                          <td className="px-3 py-2 text-right">{formatInteger(b.rows_rejected)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
          </div>
        )}
      </Drawer>
    </div>
  );
}
