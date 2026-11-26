import { useCallback, useEffect, useState } from 'react';
import {
  Card,
  EmptyState,
  ErrorState,
  LoadingState,
  OriginBadge,
  StatusBadge,
} from '../../components/ui/primitives';
import { apiClient } from '../../services/api';
import type {
  DashboardOverviewResponse,
  PublicFinancialOverviewResponse,
} from '../../types/api';
import {
  formatInteger,
  formatMoney,
  formatNumber,
  formatPct,
  formatTimestamp,
} from '../../utils/format';
import { CategoryDistributionChart, DailyTrendChart } from './OverviewCharts';

const CURRENCY_OPTIONS = ['', 'USD', 'EUR', 'GBP', 'CAD', 'SGD', 'AUD'] as const;
type OverviewMode = 'synthetic' | 'public';

export function OverviewPage() {
  const [mode, setMode] = useState<OverviewMode>('synthetic');
  const [dateFrom, setDateFrom] = useState('');
  const [dateTo, setDateTo] = useState('');
  const [currency, setCurrency] = useState('');
  const [data, setData] = useState<DashboardOverviewResponse | null>(null);
  const [publicData, setPublicData] = useState<PublicFinancialOverviewResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [publicLoading, setPublicLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const resp = await apiClient.getOverview({
        date_from: dateFrom || undefined,
        date_to: dateTo || undefined,
        currency: currency || undefined,
      });
      setData(resp);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to fetch dashboard overview.');
    } finally {
      setLoading(false);
    }
  }, [dateFrom, dateTo, currency]);

  const loadPublic = useCallback(async () => {
    setPublicLoading(true);
    setError(null);
    try {
      const resp = await apiClient.getPublicOverview();
      setPublicData(resp);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to fetch public financial overview.');
    } finally {
      setPublicLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  const handleModeChange = (nextMode: OverviewMode) => {
    setMode(nextMode);
    if (nextMode === 'public' && !publicData) {
      void loadPublic();
    }
  };

  return (
    <div className="space-y-6">
      <div className="flex flex-col gap-4 sm:flex-row sm:items-end sm:justify-between">
        <div>
          <h1 className="text-xl font-semibold text-slate-900">Warehouse Overview</h1>
          <p className="mt-1 text-sm text-slate-500">
            Curated Gold KPIs, source freshness registry, pipeline health, and batch data quality status.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <div
            className="inline-flex rounded-md border border-slate-300 bg-white p-0.5 text-xs"
            role="group"
            aria-label="Overview Data Origin Mode"
          >
            <button
              type="button"
              onClick={() => handleModeChange('synthetic')}
              className={`rounded px-3 py-1.5 font-medium transition-colors ${
                mode === 'synthetic'
                  ? 'bg-indigo-600 text-white'
                  : 'text-slate-600 hover:bg-slate-100'
              }`}
            >
              Synthetic Ledger Demo
            </button>
            <button
              type="button"
              onClick={() => handleModeChange('public')}
              className={`rounded px-3 py-1.5 font-medium transition-colors ${
                mode === 'public'
                  ? 'bg-teal-700 text-white'
                  : 'text-slate-600 hover:bg-slate-100'
              }`}
            >
              Real Public Data (SEC · FDIC · CFPB)
            </button>
          </div>
        </div>
      </div>

      {mode === 'synthetic' && (
        <div className="flex flex-wrap items-end justify-end gap-3">
          <label className="block text-xs font-medium text-slate-600">
            From
            <input
              type="date"
              value={dateFrom}
              onChange={(e) => setDateFrom(e.target.value)}
              className="mt-1 block rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800 focus:border-blue-500 focus:outline-none"
            />
          </label>
          <label className="block text-xs font-medium text-slate-600">
            To
            <input
              type="date"
              value={dateTo}
              onChange={(e) => setDateTo(e.target.value)}
              className="mt-1 block rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800 focus:border-blue-500 focus:outline-none"
            />
          </label>
          <label className="block text-xs font-medium text-slate-600">
            Currency Mode
            <select
              aria-label="Currency Mode"
              value={currency}
              onChange={(e) => setCurrency(e.target.value)}
              className="mt-1 block rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800 focus:border-blue-500 focus:outline-none"
            >
              {CURRENCY_OPTIONS.map((ccy) => (
                <option key={ccy || 'ALL'} value={ccy}>
                  {ccy ? `${ccy} (Native Currency)` : 'All Currencies (Est. USD — Static FX)'}
                </option>
              ))}
            </select>
          </label>
        </div>
      )}

      {loading && <LoadingState label="Loading warehouse overview..." />}
      {!loading && error && (
        <ErrorState
          message={error}
          onRetry={() => (mode === 'public' ? void loadPublic() : void load())}
        />
      )}

      {!loading && !error && data && mode === 'synthetic' && (
        <>
          {data.currency_context.reporting_mode === 'ESTIMATED_USD_STATIC_FX' ? (
            <div className="rounded-md border border-blue-200 bg-blue-50 px-4 py-2.5 text-xs text-blue-900">
              <OriginBadge origin="SYNTHETIC_DEMO" />{' '}
              <span className="ml-1.5 font-semibold">Estimated USD Mode (Static FX):</span>{' '}
              {data.currency_context.fx_disclaimer ?? 'Static reference FX conversion applied.'}{' '}
              Version <span className="font-mono">{data.currency_context.fx_rate_version}</span>
              {data.currency_context.fx_effective_date && ` (effective ${data.currency_context.fx_effective_date})`}.
              {data.currency_context.fx_excluded_count > 0 && (
                <span className="ml-2 font-semibold text-amber-800">
                  Excluded (missing FX rate): {formatInteger(data.currency_context.fx_excluded_count)} txns
                </span>
              )}
            </div>
          ) : (
            <div className="rounded-md border border-slate-200 bg-white px-4 py-2.5 text-xs text-slate-700">
              <OriginBadge origin="SYNTHETIC_DEMO" />{' '}
              <span className="ml-1.5 font-semibold">
                Native Currency Mode ({data.currency_context.selected_currency}):
              </span>{' '}
              Totals reflect original transaction amounts with no FX conversion applied.
            </div>
          )}

          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
            <Card className="p-4">
              <p className="text-xs font-medium text-slate-500">{data.currency_context.volume_label}</p>
              <p className="mt-2 text-2xl font-semibold text-slate-900">
                {formatMoney(data.kpis.completed_transaction_volume, data.currency_context.selected_currency)}
              </p>
              <p className="mt-1 text-xs text-slate-500">
                Completed transactions only ({formatInteger(data.kpis.completed_count)})
              </p>
            </Card>

            <Card className="p-4">
              <p className="text-xs font-medium text-slate-500">Transaction Count</p>
              <p className="mt-2 text-2xl font-semibold text-slate-900">
                {formatInteger(data.kpis.transaction_count)}
              </p>
              <p className="mt-1 text-xs text-slate-500">
                Pending: {formatInteger(data.kpis.pending_count)} · Reversed: {formatInteger(data.kpis.reversed_count)}
              </p>
            </Card>

            <Card className="p-4">
              <p className="text-xs font-medium text-slate-500">Active Customers</p>
              <p className="mt-2 text-2xl font-semibold text-slate-900">
                {formatInteger(data.kpis.active_customers)}
              </p>
              <p className="mt-1 text-xs text-slate-500">Customers with ≥1 completed txn</p>
            </Card>

            <Card className="p-4">
              <p className="text-xs font-medium text-slate-500">Failed Transaction Rate</p>
              <p className="mt-2 text-2xl font-semibold text-slate-900">
                {formatPct(data.kpis.failure_rate)}
              </p>
              <p className="mt-1 text-xs text-slate-500">
                {formatInteger(data.kpis.failed_count)} failed / {formatInteger(data.kpis.eligible_settlement_count)} settled
              </p>
            </Card>
          </div>

          <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
            <DailyTrendChart data={data.daily_trend} volumeLabel={data.currency_context.volume_unit} />
            <CategoryDistributionChart data={data.category_distribution} unitLabel={data.currency_context.volume_unit} />
          </div>
        </>
      )}

      {!loading && !error && mode === 'public' && (
        <>
          {publicLoading && <LoadingState label="Loading real public financial data..." />}
          {!publicLoading && publicData && (
            <div className="space-y-6">
              <div className="rounded-md border border-teal-200 bg-teal-50/80 px-4 py-2.5 text-xs text-teal-900">
                <OriginBadge origin="REAL_PUBLIC" />{' '}
                <span className="ml-1.5 font-semibold">Official U.S. Public Financial Datasets:</span>{' '}
                Independently sourced from SEC EDGAR XBRL APIs, FDIC BankFind Call Reports (native{' '}
                <span className="font-mono">$000s</span> &amp; scaled USD), and the CFPB Consumer Complaint Database.
              </div>

              <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
                <Card className="p-4">
                  <p className="text-xs font-medium text-slate-500">SEC EDGAR Filers &amp; Canonical Facts</p>
                  <p className="mt-2 text-2xl font-semibold text-slate-900">
                    {formatInteger(publicData.sec_companies_count)} Filers
                  </p>
                  <p className="mt-1 text-xs text-slate-500">
                    {formatInteger(publicData.sec_canonical_facts_count)} canonical ·{' '}
                    {formatInteger(publicData.sec_observations_count)} historical observations
                  </p>
                </Card>

                <Card className="p-4">
                  <p className="text-xs font-medium text-slate-500">FDIC Insured Institutions</p>
                  <p className="mt-2 text-2xl font-semibold text-slate-900">
                    {formatInteger(publicData.fdic_institutions_count)} Banks
                  </p>
                  <p className="mt-1 text-xs text-slate-500">
                    {formatInteger(publicData.fdic_financials_count)} quarterly Call Report observations
                  </p>
                </Card>

                <Card className="p-4">
                  <p className="text-xs font-medium text-slate-500">CFPB Public Complaints</p>
                  <p className="mt-2 text-2xl font-semibold text-slate-900">
                    {formatInteger(publicData.cfpb_complaints_count)}
                  </p>
                  <p className="mt-1 text-xs text-slate-500">
                    Opaque string IDs · search_after cursor pagination
                  </p>
                </Card>

                <Card className="p-4">
                  <p className="text-xs font-medium text-slate-500">CFPB Timely Response Rate</p>
                  <p className="mt-2 text-2xl font-semibold text-emerald-700">
                    {publicData.cfpb_timely_rate_pct.toFixed(2)}%
                  </p>
                  <p className="mt-1 text-xs text-slate-500">Share of complaints with timely company response</p>
                </Card>
              </div>

              <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
                <Card className="p-5">
                  <div className="flex items-center justify-between">
                    <h3 className="text-sm font-semibold text-slate-900">
                      SEC EDGAR Latest Canonical Financial Summary
                    </h3>
                    <OriginBadge origin="REAL_PUBLIC" />
                  </div>
                  {publicData.sec_latest_annual_filings.length === 0 ? (
                    <p className="mt-4 text-xs text-slate-500">
                      No SEC EDGAR filings loaded yet. Trigger <span className="font-mono">finvault_sec_edgar_pipeline</span> from Pipelines.
                    </p>
                  ) : (
                    <div className="mt-3 overflow-x-auto">
                      <table className="w-full text-left text-xs">
                        <thead>
                          <tr className="border-b border-slate-200 text-slate-500">
                            <th className="py-2 font-medium">Company</th>
                            <th className="py-2 font-medium">Period End</th>
                            <th className="py-2 text-right font-medium">Top-Line ($ USD)</th>
                            <th className="py-2 text-right font-medium">Assets ($ USD)</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-slate-100">
                          {publicData.sec_latest_annual_filings.map((row) => (
                            <tr key={`${row.cik}-${row.period_end_date}`}>
                              <td className="py-2 font-medium text-slate-800">
                                {row.primary_ticker ? `${row.primary_ticker} · ` : ''}
                                {row.entity_name}
                              </td>
                              <td className="py-2 text-slate-600">
                                {row.period_end_date} ({row.latest_form ?? row.period_type})
                              </td>
                              <td className="py-2 text-right font-mono text-slate-800">
                                {row.revenue_usd ? `$${formatNumber(row.revenue_usd)}` : '—'}
                              </td>
                              <td className="py-2 text-right font-mono text-slate-800">
                                {row.total_assets_usd ? `$${formatNumber(row.total_assets_usd)}` : '—'}
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </Card>

                <Card className="p-5">
                  <div className="flex items-center justify-between">
                    <h3 className="text-sm font-semibold text-slate-900">
                      FDIC Top Institutions (Native $000s &amp; Scaled $)
                    </h3>
                    <OriginBadge origin="REAL_PUBLIC" />
                  </div>
                  {publicData.fdic_top_institutions.length === 0 ? (
                    <p className="mt-4 text-xs text-slate-500">
                      No FDIC Call Report records loaded yet. Trigger <span className="font-mono">finvault_fdic_pipeline</span> from Pipelines.
                    </p>
                  ) : (
                    <div className="mt-3 overflow-x-auto">
                      <table className="w-full text-left text-xs">
                        <thead>
                          <tr className="border-b border-slate-200 text-slate-500">
                            <th className="py-2 font-medium">Institution (CERT)</th>
                            <th className="py-2 font-medium">Report Date</th>
                            <th className="py-2 text-right font-medium">Assets ($000s)</th>
                            <th className="py-2 text-right font-medium">Bank Equity EQ ($000s)</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-slate-100">
                          {publicData.fdic_top_institutions.slice(0, 8).map((b) => (
                            <tr key={`${b.cert}-${b.repdte}`}>
                              <td className="py-2 font-medium text-slate-800">
                                {b.institution_name} ({b.cert})
                              </td>
                              <td className="py-2 text-slate-600">{b.repdte}</td>
                              <td className="py-2 text-right font-mono text-slate-800">
                                {formatInteger(b.asset_thousands)}
                              </td>
                              <td className="py-2 text-right font-mono text-slate-700">
                                {b.eq_thousands !== null ? formatInteger(b.eq_thousands) : '—'}
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </Card>
              </div>
            </div>
          )}
        </>
      )}

      {!loading && !error && data && (
        <>
          {data.sources_status && data.sources_status.length > 0 && (
            <Card className="p-5">
              <div className="flex flex-col gap-1 sm:flex-row sm:items-center sm:justify-between">
                <div>
                  <h3 className="text-sm font-semibold text-slate-900">
                    Warehouse Data Sources &amp; Freshness Inventory
                  </h3>
                  <p className="text-xs text-slate-500">
                    Explicit origin labeling, last successful ingestion time, and Silver/Gold record counts for every registered source.
                  </p>
                </div>
              </div>
              <div className="mt-3 overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead>
                    <tr className="border-b border-slate-200 text-slate-500">
                      <th className="py-2 font-medium">Source Dataset</th>
                      <th className="py-2 font-medium">Origin</th>
                      <th className="py-2 font-medium">Provider</th>
                      <th className="py-2 font-medium">Last Successful Ingestion</th>
                      <th className="py-2 text-right font-medium">Silver Rows</th>
                      <th className="py-2 text-right font-medium">Gold Rows</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100">
                    {data.sources_status.map((src) => (
                      <tr key={src.source_name}>
                        <td className="py-2 font-medium text-slate-800">
                          <span className="font-mono">{src.source_name}</span>
                          <span className="ml-2 text-slate-500">{src.display_name}</span>
                        </td>
                        <td className="py-2">
                          <OriginBadge origin={src.data_origin} />
                        </td>
                        <td className="py-2 text-slate-600">{src.provider}</td>
                        <td className="py-2 text-slate-600">
                          {src.last_successful_ingested_at
                            ? formatTimestamp(src.last_successful_ingested_at)
                            : 'Not ingested yet'}
                        </td>
                        <td className="py-2 text-right font-mono text-slate-700">
                          {formatInteger(src.silver_row_count)}
                        </td>
                        <td className="py-2 text-right font-mono font-semibold text-slate-900">
                          {formatInteger(src.gold_row_count)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </Card>
          )}

          <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
            <Card className="p-5">
              <h3 className="text-sm font-semibold text-slate-900">Native Currency Breakdown</h3>
              {data.currency_breakdown.length === 0 ? (
                <p className="mt-4 text-sm text-slate-500">No transaction records loaded.</p>
              ) : (
                <div className="mt-3 overflow-x-auto">
                  <table className="w-full text-left text-xs">
                    <thead>
                      <tr className="border-b border-slate-200 text-slate-500">
                        <th className="py-2 font-medium">Currency</th>
                        <th className="py-2 text-right font-medium">Completed</th>
                        <th className="py-2 text-right font-medium">Native Volume</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-100">
                      {data.currency_breakdown.map((row) => (
                        <tr key={row.currency}>
                          <td className="py-2 font-medium text-slate-800">{row.currency}</td>
                          <td className="py-2 text-right text-slate-600">{formatInteger(row.completed_count)}</td>
                          <td className="py-2 text-right font-mono text-slate-800">
                            {formatNumber(row.completed_volume_native)}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </Card>

            <Card className="p-5">
              <h3 className="text-sm font-semibold text-slate-900">Recent Pipeline Runs</h3>
              {data.recent_pipeline_runs.length === 0 ? (
                <p className="mt-4 text-sm text-slate-500">No pipeline runs recorded yet.</p>
              ) : (
                <div className="mt-3 space-y-2.5">
                  {data.recent_pipeline_runs.map((run) => (
                    <div key={run.run_id} className="flex items-center justify-between border-b border-slate-100 pb-2 last:border-b-0">
                      <div className="min-w-0 pr-2">
                        <div className="flex items-center gap-1.5">
                          <p className="truncate font-mono text-xs font-medium text-slate-800">{run.run_id}</p>
                          <OriginBadge origin={run.data_origin} />
                        </div>
                        <p className="text-xs text-slate-500">
                          {formatTimestamp(run.started_at)} · {formatInteger(run.rows_accepted)}/{formatInteger(run.rows_received)} accepted
                        </p>
                      </div>
                      <StatusBadge status={run.status} />
                    </div>
                  ))}
                </div>
              )}
            </Card>

            <Card className="p-5">
              <h3 className="text-sm font-semibold text-slate-900">Data Quality &amp; Latest Batches</h3>
              <div className="mt-3 grid grid-cols-2 gap-3 rounded-md bg-slate-50 p-3 text-xs">
                <div>
                  <span className="text-slate-500">Quality Score</span>
                  <p className="mt-0.5 text-base font-semibold text-slate-900">
                    {data.quality_summary.quality_score_pct.toFixed(2)}%
                  </p>
                </div>
                <div>
                  <span className="text-slate-500">Open Quarantine</span>
                  <p className="mt-0.5 text-base font-semibold text-slate-900">
                    {formatInteger(data.quality_summary.open_issue_count)}
                  </p>
                </div>
                <div className="col-span-2 text-[11px] text-slate-500">
                  Accepted: {formatInteger(data.quality_summary.total_rows_accepted)} / Checked:{' '}
                  {formatInteger(data.quality_summary.total_rows_checked)} · Rejected:{' '}
                  {formatInteger(data.quality_summary.total_rows_rejected)}
                </div>
              </div>
              {data.latest_batches.length === 0 ? (
                <EmptyState title="No Batches" description="No ingestion batches registered yet." />
              ) : (
                <div className="mt-3 space-y-2">
                  {data.latest_batches.slice(0, 3).map((b) => (
                    <div key={b.batch_id} className="flex items-center justify-between text-xs">
                      <div className="flex items-center gap-1.5">
                        <span className="font-medium text-slate-700">{b.source_name}</span>
                        <OriginBadge origin={b.data_origin} />
                      </div>
                      <StatusBadge status={b.status} />
                    </div>
                  ))}
                </div>
              )}
            </Card>
          </div>
        </>
      )}
    </div>
  );
}
