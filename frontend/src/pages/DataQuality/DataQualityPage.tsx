import { useCallback, useEffect, useState } from 'react';
import {
  Card,
  Drawer,
  EmptyState,
  ErrorState,
  LoadingState,
  OriginBadge,
  PaginationBar,
  StatusBadge,
} from '../../components/ui/primitives';
import { apiClient } from '../../services/api';
import type {
  DataQualitySummaryResponse,
  QualityIssueDetailResponse,
  QualityIssueListResponse,
} from '../../types/api';
import { formatInteger, formatTimestamp } from '../../utils/format';

export function DataQualityPage() {
  const [summary, setSummary] = useState<DataQualitySummaryResponse | null>(null);
  const [issuesData, setIssuesData] = useState<QualityIssueListResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const [originFilter, setOriginFilter] = useState('');
  const [sourceFilter, setSourceFilter] = useState('');
  const [severityFilter, setSeverityFilter] = useState('');
  const [reviewFilter, setReviewFilter] = useState('');
  const [search, setSearch] = useState('');
  const [page, setPage] = useState(1);

  const [selectedIssue, setSelectedIssue] = useState<QualityIssueDetailResponse | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [reviewNote, setReviewNote] = useState('');
  const [savingReview, setSavingReview] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [sumRes, listRes] = await Promise.all([
        apiClient.getQualitySummary(),
        apiClient.listQualityIssues({
          source_name: sourceFilter || undefined,
          data_origin: originFilter || undefined,
          severity: severityFilter || undefined,
          review_status: reviewFilter || undefined,
          search: search || undefined,
          page,
          page_size: 20,
        }),
      ]);
      setSummary(sumRes);
      setIssuesData(listRes);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to fetch data quality metrics.');
    } finally {
      setLoading(false);
    }
  }, [originFilter, sourceFilter, severityFilter, reviewFilter, search, page]);

  useEffect(() => {
    void load();
  }, [load]);

  const openIssueDetail = async (issueId: number) => {
    setDetailLoading(true);
    try {
      const detail = await apiClient.getQualityIssueDetail(issueId);
      setSelectedIssue(detail);
      setReviewNote(detail.review_note ?? '');
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to fetch issue details.');
    } finally {
      setDetailLoading(false);
    }
  };

  const handleUpdateReviewStatus = async (nextStatus: 'OPEN' | 'REVIEWED' | 'RESOLVED' | 'IGNORED') => {
    if (!selectedIssue) return;
    setSavingReview(true);
    try {
      const updated = await apiClient.updateQualityIssueStatus(
        selectedIssue.issue_id,
        nextStatus,
        reviewNote || undefined
      );
      setSelectedIssue(updated);
      await load();
    } finally {
      setSavingReview(false);
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold text-slate-900">Data Quality &amp; Quarantine</h1>
        <p className="mt-1 text-sm text-slate-500">
          Inspect validation metrics and quarantined records across real public APIs and synthetic demo datasets without altering immutable Bronze source data.
        </p>
      </div>

      {loading && <LoadingState label="Loading data quality report..." />}
      {!loading && error && <ErrorState message={error} onRetry={() => void load()} />}
      {!loading && !error && summary && issuesData && (
        <>
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
            <Card className="p-4">
              <p className="text-xs font-medium text-slate-500">Rows Checked</p>
              <p className="mt-2 text-2xl font-semibold text-slate-900">
                {formatInteger(summary.total_rows_checked)}
              </p>
              <p className="mt-1 text-xs text-slate-500">
                Late arrivals accepted: {formatInteger(summary.total_late_arrivals)}
              </p>
            </Card>
            <Card className="p-4">
              <p className="text-xs font-medium text-slate-500">Accepted (Silver)</p>
              <p className="mt-2 text-2xl font-semibold text-emerald-700">
                {formatInteger(summary.total_rows_accepted)}
              </p>
              <p className="mt-1 text-xs text-slate-500">Standardized &amp; deduplicated</p>
            </Card>
            <Card className="p-4">
              <p className="text-xs font-medium text-slate-500">Quarantined (Rejected)</p>
              <p className="mt-2 text-2xl font-semibold text-rose-700">
                {formatInteger(summary.total_rows_rejected)}
              </p>
              <p className="mt-1 text-xs text-slate-500">
                Duplicates: {formatInteger(summary.total_duplicates)} · FK orphans: {formatInteger(summary.total_referential_failures)}
              </p>
            </Card>
            <Card className="p-4">
              <p className="text-xs font-medium text-slate-500">Acceptance Score</p>
              <p className="mt-2 text-2xl font-semibold text-slate-900">
                {summary.quality_score_pct.toFixed(2)}%
              </p>
              <p className="mt-1 font-mono text-[10px] text-slate-500">{summary.quality_score_formula}</p>
            </Card>
          </div>

          <Card className="p-4">
            <div className="flex flex-wrap items-center gap-3">
              <input
                type="text"
                placeholder="Search record ID, rule, or explanation..."
                value={search}
                onChange={(e) => {
                  setSearch(e.target.value);
                  setPage(1);
                }}
                className="w-64 rounded-md border border-slate-300 px-3 py-1.5 text-sm text-slate-800 focus:border-blue-500 focus:outline-none"
              />
              <select
                aria-label="Filter Origin"
                value={originFilter}
                onChange={(e) => {
                  setOriginFilter(e.target.value);
                  setPage(1);
                }}
                className="rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800"
              >
                <option value="">All Data Origins</option>
                <option value="REAL_PUBLIC">REAL_PUBLIC</option>
                <option value="SYNTHETIC_DEMO">SYNTHETIC_DEMO</option>
              </select>
              <select
                aria-label="Filter Dataset"
                value={sourceFilter}
                onChange={(e) => {
                  setSourceFilter(e.target.value);
                  setPage(1);
                }}
                className="rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800"
              >
                <option value="">All Datasets</option>
                <option value="sec_submissions">sec_submissions</option>
                <option value="sec_companyfacts">sec_companyfacts</option>
                <option value="fdic_institutions">fdic_institutions</option>
                <option value="fdic_financials">fdic_financials</option>
                <option value="cfpb_complaints">cfpb_complaints</option>
                <option value="customers">customers</option>
                <option value="accounts">accounts</option>
                <option value="transactions">transactions</option>
                <option value="loans">loans</option>
                <option value="account_snapshots">account_snapshots</option>
              </select>
              <select
                aria-label="Filter Severity"
                value={severityFilter}
                onChange={(e) => {
                  setSeverityFilter(e.target.value);
                  setPage(1);
                }}
                className="rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800"
              >
                <option value="">All Severities</option>
                <option value="ERROR">ERROR</option>
                <option value="WARNING">WARNING</option>
                <option value="INFO">INFO</option>
              </select>
              <select
                aria-label="Filter Review Status"
                value={reviewFilter}
                onChange={(e) => {
                  setReviewFilter(e.target.value);
                  setPage(1);
                }}
                className="rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800"
              >
                <option value="">All Review Statuses</option>
                <option value="OPEN">OPEN</option>
                <option value="REVIEWED">REVIEWED</option>
                <option value="RESOLVED">RESOLVED</option>
                <option value="IGNORED">IGNORED</option>
              </select>
            </div>
          </Card>

          {issuesData.items.length === 0 ? (
            <EmptyState
              title="No Quarantined Issues Match Filters"
              description="Adjust your filters or run a batch with quality anomalies to inspect quarantined rows."
            />
          ) : (
            <Card className="overflow-hidden">
              <div className="overflow-x-auto">
                <table className="w-full text-left text-sm">
                  <thead className="border-b border-slate-200 bg-slate-50 text-xs text-slate-600">
                    <tr>
                      <th className="px-4 py-3 font-medium">Dataset</th>
                      <th className="px-4 py-3 font-medium">Origin</th>
                      <th className="px-4 py-3 font-medium">Record ID</th>
                      <th className="px-4 py-3 font-medium">Failed Rule</th>
                      <th className="px-4 py-3 font-medium">Explanation</th>
                      <th className="px-4 py-3 font-medium">Severity</th>
                      <th className="px-4 py-3 font-medium">Review</th>
                      <th className="px-4 py-3 text-right font-medium">Inspect</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100">
                    {issuesData.items.map((issue) => (
                      <tr key={issue.issue_id} className="hover:bg-slate-50">
                        <td className="px-4 py-2.5 font-medium text-slate-800">{issue.source_name}</td>
                        <td className="px-4 py-2.5">
                          <OriginBadge origin={issue.data_origin} />
                        </td>
                        <td className="px-4 py-2.5 font-mono text-xs text-slate-700">
                          {issue.source_record_id || '(blank)'}
                        </td>
                        <td className="px-4 py-2.5 font-mono text-xs text-slate-800">{issue.failed_rule_code}</td>
                        <td className="px-4 py-2.5 text-xs text-slate-600">{issue.explanation}</td>
                        <td className="px-4 py-2.5">
                          <StatusBadge status={issue.severity} />
                        </td>
                        <td className="px-4 py-2.5">
                          <StatusBadge status={issue.review_status} />
                        </td>
                        <td className="px-4 py-2.5 text-right">
                          <button
                            type="button"
                            onClick={() => void openIssueDetail(issue.issue_id)}
                            className="text-xs font-medium text-blue-600 hover:text-blue-800"
                          >
                            View Raw
                          </button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <PaginationBar
                page={issuesData.pagination.page}
                totalPages={issuesData.pagination.total_pages}
                totalItems={issuesData.pagination.total_items}
                onPageChange={(next) => setPage(next)}
              />
            </Card>
          )}
        </>
      )}

      <Drawer
        open={selectedIssue !== null || detailLoading}
        title={selectedIssue ? `Quarantine Issue #${selectedIssue.issue_id}` : 'Loading Issue...'}
        subtitle={
          selectedIssue
            ? `${selectedIssue.source_name} · Batch ${selectedIssue.batch_id} · Row ${selectedIssue.source_row_number}`
            : undefined
        }
        onClose={() => setSelectedIssue(null)}
      >
        {detailLoading && <LoadingState label="Loading original record..." />}
        {selectedIssue && (
          <div className="space-y-5 text-sm">
            <div className="grid grid-cols-2 gap-3 rounded-md border border-slate-200 bg-slate-50 p-3 text-xs">
              <div>
                <span className="text-slate-500">Failed Rule</span>
                <p className="mt-0.5 font-mono font-semibold text-slate-900">
                  {selectedIssue.failed_rule_code} — {selectedIssue.failed_rule_name}
                </p>
              </div>
              <div>
                <span className="text-slate-500">Dimension / Detected</span>
                <p className="mt-0.5 text-slate-800">
                  {selectedIssue.quality_dimension} · {formatTimestamp(selectedIssue.detected_at)}
                </p>
              </div>
              <div className="col-span-2">
                <span className="text-slate-500">Explanation</span>
                <p className="mt-0.5 text-slate-800">{selectedIssue.explanation}</p>
              </div>
            </div>

            <div>
              <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-500">
                Original Raw Record (Read-Only)
              </h3>
              <pre className="mt-2 overflow-x-auto rounded-md bg-slate-900 p-3.5 text-xs text-slate-100">
                {JSON.stringify(selectedIssue.raw_record, null, 2)}
              </pre>
            </div>

            <div className="border-t border-slate-200 pt-4">
              <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-500">Review Status</h3>
              <label className="mt-2 block text-xs font-medium text-slate-700">
                Review Note (optional)
                <input
                  type="text"
                  value={reviewNote}
                  onChange={(e) => setReviewNote(e.target.value)}
                  className="mt-1 block w-full rounded-md border border-slate-300 px-2.5 py-1.5 text-sm text-slate-800"
                />
              </label>
              <div className="mt-3 flex flex-wrap gap-2">
                {(['OPEN', 'REVIEWED', 'RESOLVED', 'IGNORED'] as const).map((st) => (
                  <button
                    key={st}
                    type="button"
                    disabled={savingReview}
                    onClick={() => void handleUpdateReviewStatus(st)}
                    className={`rounded-md border px-3 py-1.5 text-xs font-medium ${
                      selectedIssue.review_status === st
                        ? 'border-blue-600 bg-blue-600 text-white'
                        : 'border-slate-300 bg-white text-slate-700 hover:bg-slate-50'
                    }`}
                  >
                    Mark {st}
                  </button>
                ))}
              </div>
            </div>
          </div>
        )}
      </Drawer>
    </div>
  );
}
