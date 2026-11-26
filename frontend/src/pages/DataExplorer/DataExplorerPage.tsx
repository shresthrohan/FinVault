import { useCallback, useEffect, useState } from 'react';
import { Download } from 'lucide-react';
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
  ExplorerAccountItem,
  ExplorerCfpbComplaintItem,
  ExplorerCustomerDetailResponse,
  ExplorerCustomerItem,
  ExplorerFdicFinancialItem,
  ExplorerLoanItem,
  ExplorerSecFilingItem,
  ExplorerTransactionItem,
  PaginationMeta,
} from '../../types/api';
import { formatInteger, formatNumber, formatTimestamp } from '../../utils/format';

type ExplorerOriginGroup = 'synthetic' | 'public';
type SyntheticDataset = 'transactions' | 'customers' | 'accounts' | 'loans';
type PublicDataset = 'sec-filings' | 'fdic-financials' | 'cfpb-complaints';
type ExplorerDataset = SyntheticDataset | PublicDataset;

const SYNTHETIC_TABS: Array<{ id: SyntheticDataset; label: string }> = [
  { id: 'transactions', label: 'Transactions' },
  { id: 'customers', label: 'Customers' },
  { id: 'accounts', label: 'Accounts' },
  { id: 'loans', label: 'Loans' },
];

const PUBLIC_TABS: Array<{ id: PublicDataset; label: string }> = [
  { id: 'sec-filings', label: 'SEC Filings' },
  { id: 'fdic-financials', label: 'FDIC Financials' },
  { id: 'cfpb-complaints', label: 'CFPB Complaints' },
];

export function DataExplorerPage() {
  const [originGroup, setOriginGroup] = useState<ExplorerOriginGroup>('synthetic');
  const [dataset, setDataset] = useState<ExplorerDataset>('transactions');
  const [secViewMode, setSecViewMode] = useState<'canonical' | 'observations'>('canonical');
  const [secFormFilter, setSecFormFilter] = useState('');
  const [fdicStateFilter, setFdicStateFilter] = useState('');
  const [cfpbTimelyFilter, setCfpbTimelyFilter] = useState('');
  const [search, setSearch] = useState('');
  const [currencyFilter, setCurrencyFilter] = useState('');
  const [statusFilter, setStatusFilter] = useState('');
  const [segmentFilter, setSegmentFilter] = useState('');
  const [sortDir, setSortDir] = useState<'asc' | 'desc'>('desc');
  const [page, setPage] = useState(1);

  const [items, setItems] = useState<Array<Record<string, unknown>>>([]);
  const [pagination, setPagination] = useState<PaginationMeta>({
    page: 1,
    page_size: 25,
    total_items: 0,
    total_pages: 0,
  });
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const [selectedRecord, setSelectedRecord] = useState<Record<string, unknown> | null>(null);
  const [customerHistory, setCustomerHistory] = useState<ExplorerCustomerDetailResponse | null>(null);

  const switchDataset = (next: ExplorerDataset) => {
    setItems([]);
    setDataset(next);
    setSearch('');
    setCurrencyFilter('');
    setStatusFilter('');
    setSegmentFilter('');
    setSecFormFilter('');
    setFdicStateFilter('');
    setCfpbTimelyFilter('');
    setSortDir(next === 'customers' || next === 'accounts' ? 'asc' : 'desc');
    setPage(1);
    setSelectedRecord(null);
    setCustomerHistory(null);
  };

  const switchOriginGroup = (nextGroup: ExplorerOriginGroup) => {
    setOriginGroup(nextGroup);
    if (nextGroup === 'synthetic') {
      switchDataset('transactions');
    } else {
      switchDataset('sec-filings');
    }
  };

  const buildFilterParams = useCallback(() => {
    const base: Record<string, string | number | boolean | undefined> = {
      search: search || undefined,
      sort_dir: sortDir,
      page,
      page_size: 25,
    };
    if (dataset === 'transactions') {
      base.currency = currencyFilter || undefined;
      base.transaction_status = statusFilter || undefined;
    } else if (dataset === 'customers') {
      base.customer_segment = segmentFilter || undefined;
    } else if (dataset === 'accounts') {
      base.currency = currencyFilter || undefined;
      base.account_status = statusFilter || undefined;
    } else if (dataset === 'loans') {
      base.loan_status = statusFilter || undefined;
    } else if (dataset === 'sec-filings') {
      base.view_mode = secViewMode;
      base.form = secFormFilter || undefined;
    } else if (dataset === 'fdic-financials') {
      base.state_code = fdicStateFilter || undefined;
    } else if (dataset === 'cfpb-complaints') {
      base.timely = cfpbTimelyFilter || undefined;
    }
    return base;
  }, [
    dataset,
    search,
    currencyFilter,
    statusFilter,
    segmentFilter,
    secViewMode,
    secFormFilter,
    fdicStateFilter,
    cfpbTimelyFilter,
    sortDir,
    page,
  ]);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const params = buildFilterParams();
      if (dataset === 'transactions') {
        const res = await apiClient.listExplorerTransactions(params as Record<string, string | number | undefined>);
        setItems(res.items as unknown as Array<Record<string, unknown>>);
        setPagination(res.pagination);
      } else if (dataset === 'customers') {
        const res = await apiClient.listExplorerCustomers(params);
        setItems(res.items as unknown as Array<Record<string, unknown>>);
        setPagination(res.pagination);
      } else if (dataset === 'accounts') {
        const res = await apiClient.listExplorerAccounts(params as Record<string, string | number | undefined>);
        setItems(res.items as unknown as Array<Record<string, unknown>>);
        setPagination(res.pagination);
      } else if (dataset === 'loans') {
        const res = await apiClient.listExplorerLoans(params as Record<string, string | number | undefined>);
        setItems(res.items as unknown as Array<Record<string, unknown>>);
        setPagination(res.pagination);
      } else if (dataset === 'sec-filings') {
        const res = await apiClient.listExplorerSecFilings(params as Record<string, string | number | undefined>);
        setItems(res.items as unknown as Array<Record<string, unknown>>);
        setPagination(res.pagination);
      } else if (dataset === 'fdic-financials') {
        const res = await apiClient.listExplorerFdicFinancials(params as Record<string, string | number | undefined>);
        setItems(res.items as unknown as Array<Record<string, unknown>>);
        setPagination(res.pagination);
      } else {
        const res = await apiClient.listExplorerCfpbComplaints(params as Record<string, string | number | undefined>);
        setItems(res.items as unknown as Array<Record<string, unknown>>);
        setPagination(res.pagination);
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to query Data Explorer.');
    } finally {
      setLoading(false);
    }
  }, [dataset, buildFilterParams]);

  useEffect(() => {
    void load();
  }, [load]);

  const inspectRecord = async (record: Record<string, unknown>) => {
    setSelectedRecord(record);
    setCustomerHistory(null);
    if (dataset === 'customers' && typeof record.customer_id === 'string') {
      try {
        const detail = await apiClient.getExplorerCustomerDetail(record.customer_id);
        setCustomerHistory(detail);
      } catch {
        // Keep base record visible even if history request fails.
      }
    }
  };

  const csvExportUrl = apiClient.getExplorerCsvUrl(dataset, buildFilterParams());
  const activeTabs = originGroup === 'synthetic' ? SYNTHETIC_TABS : PUBLIC_TABS;

  return (
    <div className="space-y-6">
      <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="text-xl font-semibold text-slate-900">Data Explorer</h1>
          <p className="mt-1 text-sm text-slate-500">
            Browse curated Gold models across synthetic banking datasets and real public financial records (SEC EDGAR, FDIC, CFPB).
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <div
            className="inline-flex rounded-md border border-slate-300 bg-white p-0.5 text-xs"
            role="group"
            aria-label="Explorer Data Origin Group"
          >
            <button
              type="button"
              onClick={() => switchOriginGroup('synthetic')}
              className={`rounded px-3 py-1.5 font-medium transition-colors ${
                originGroup === 'synthetic'
                  ? 'bg-indigo-600 text-white'
                  : 'text-slate-600 hover:bg-slate-100'
              }`}
            >
              Synthetic Demo Datasets
            </button>
            <button
              type="button"
              onClick={() => switchOriginGroup('public')}
              className={`rounded px-3 py-1.5 font-medium transition-colors ${
                originGroup === 'public'
                  ? 'bg-teal-700 text-white'
                  : 'text-slate-600 hover:bg-slate-100'
              }`}
            >
              Real Public Datasets
            </button>
          </div>

          <a
            href={csvExportUrl}
            className="inline-flex items-center gap-1.5 rounded-md border border-slate-300 bg-white px-3 py-2 text-xs font-medium text-slate-700 hover:bg-slate-50"
          >
            <Download className="h-3.5 w-3.5" />
            Export CSV
          </a>
        </div>
      </div>

      <div className="flex items-center justify-between border-b border-slate-200">
        <nav className="-mb-px flex gap-6" aria-label="Explorer datasets">
          {activeTabs.map((tab) => (
            <button
              key={tab.id}
              type="button"
              onClick={() => switchDataset(tab.id)}
              className={`border-b-2 pb-2.5 text-sm font-medium ${
                dataset === tab.id
                  ? 'border-blue-600 text-blue-600'
                  : 'border-transparent text-slate-500 hover:border-slate-300 hover:text-slate-700'
              }`}
            >
              {tab.label}
            </button>
          ))}
        </nav>
        <div className="pb-2">
          <OriginBadge origin={originGroup === 'public' ? 'REAL_PUBLIC' : 'SYNTHETIC_DEMO'} />
        </div>
      </div>

      <Card className="p-4">
        <div className="flex flex-wrap items-center gap-3">
          <input
            type="text"
            placeholder={`Search ${dataset}...`}
            value={search}
            onChange={(e) => {
              setSearch(e.target.value);
              setPage(1);
            }}
            className="w-64 rounded-md border border-slate-300 px-3 py-1.5 text-sm text-slate-800 focus:border-blue-500 focus:outline-none"
          />

          {(dataset === 'transactions' || dataset === 'accounts') && (
            <select
              aria-label="Currency Filter"
              value={currencyFilter}
              onChange={(e) => {
                setCurrencyFilter(e.target.value);
                setPage(1);
              }}
              className="rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800"
            >
              <option value="">All Currencies</option>
              {['USD', 'EUR', 'GBP', 'CAD', 'SGD', 'AUD'].map((c) => (
                <option key={c} value={c}>
                  {c}
                </option>
              ))}
            </select>
          )}

          {dataset === 'customers' && (
            <select
              aria-label="Segment Filter"
              value={segmentFilter}
              onChange={(e) => {
                setSegmentFilter(e.target.value);
                setPage(1);
              }}
              className="rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800"
            >
              <option value="">All Segments</option>
              {['RETAIL', 'AFFLUENT', 'SMB', 'INSTITUTIONAL'].map((s) => (
                <option key={s} value={s}>
                  {s}
                </option>
              ))}
            </select>
          )}

          {(dataset === 'transactions' || dataset === 'accounts' || dataset === 'loans') && (
            <select
              aria-label="Status Filter"
              value={statusFilter}
              onChange={(e) => {
                setStatusFilter(e.target.value);
                setPage(1);
              }}
              className="rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800"
            >
              <option value="">All Statuses</option>
              {(dataset === 'transactions'
                ? ['COMPLETED', 'FAILED', 'PENDING', 'REVERSED']
                : dataset === 'accounts'
                  ? ['ACTIVE', 'FROZEN', 'CLOSED']
                  : ['ACTIVE', 'PAID_OFF', 'DEFAULTED', 'UNDER_REVIEW']
              ).map((st) => (
                <option key={st} value={st}>
                  {st}
                </option>
              ))}
            </select>
          )}

          {dataset === 'sec-filings' && (
            <>
              <select
                aria-label="SEC View Mode"
                value={secViewMode}
                onChange={(e) => {
                  setSecViewMode(e.target.value as 'canonical' | 'observations');
                  setPage(1);
                }}
                className="rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800"
              >
                <option value="canonical">Canonical Latest Period Facts</option>
                <option value="observations">All Historical Filing Observations</option>
              </select>
              <select
                aria-label="SEC Form Filter"
                value={secFormFilter}
                onChange={(e) => {
                  setSecFormFilter(e.target.value);
                  setPage(1);
                }}
                className="rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800"
              >
                <option value="">All Forms</option>
                {['10-K', '10-Q', '10-K/A', '10-Q/A', '8-K'].map((fm) => (
                  <option key={fm} value={fm}>
                    {fm}
                  </option>
                ))}
              </select>
            </>
          )}

          {dataset === 'fdic-financials' && (
            <input
              type="text"
              aria-label="State Code Filter"
              placeholder="State (e.g. OH, NC)..."
              value={fdicStateFilter}
              onChange={(e) => {
                setFdicStateFilter(e.target.value);
                setPage(1);
              }}
              className="w-36 rounded-md border border-slate-300 px-3 py-1.5 text-sm text-slate-800"
            />
          )}

          {dataset === 'cfpb-complaints' && (
            <select
              aria-label="Timely Response Filter"
              value={cfpbTimelyFilter}
              onChange={(e) => {
                setCfpbTimelyFilter(e.target.value);
                setPage(1);
              }}
              className="rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-sm text-slate-800"
            >
              <option value="">All Timely Flags</option>
              <option value="Yes">Timely: Yes</option>
              <option value="No">Timely: No</option>
            </select>
          )}

          <button
            type="button"
            onClick={() => setSortDir((d) => (d === 'asc' ? 'desc' : 'asc'))}
            className="rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-50"
          >
            Sort: {sortDir.toUpperCase()}
          </button>
        </div>
      </Card>

      {loading && <LoadingState label={`Loading ${dataset}...`} />}
      {!loading && error && <ErrorState message={error} onRetry={() => void load()} />}
      {!loading && !error && items.length === 0 && (
        <EmptyState title="No Matching Records" description="Try clearing search or filter criteria." />
      )}
      {!loading && !error && items.length > 0 && (
        <Card className="overflow-hidden">
          <div className="overflow-x-auto">
            {dataset === 'transactions' && (
              <table className="w-full text-left text-sm">
                <thead className="border-b border-slate-200 bg-slate-50 text-xs text-slate-600">
                  <tr>
                    <th className="px-4 py-3 font-medium">Transaction ID</th>
                    <th className="px-4 py-3 font-medium">Customer</th>
                    <th className="px-4 py-3 font-medium">Timestamp</th>
                    <th className="px-4 py-3 font-medium">Category</th>
                    <th className="px-4 py-3 font-medium">Method</th>
                    <th className="px-4 py-3 text-right font-medium">Native Amount</th>
                    <th className="px-4 py-3 text-right font-medium">Est. USD</th>
                    <th className="px-4 py-3 font-medium">Status</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {(items as unknown as ExplorerTransactionItem[]).map((t) => (
                    <tr
                      key={t.transaction_id}
                      onClick={() => void inspectRecord(t as unknown as Record<string, unknown>)}
                      className="cursor-pointer hover:bg-slate-50"
                    >
                      <td className="px-4 py-2.5 font-mono text-xs font-medium text-blue-700">{t.transaction_id}</td>
                      <td className="px-4 py-2.5 font-mono text-xs text-slate-600">{t.customer_id}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-600">{formatTimestamp(t.transaction_timestamp)}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-700">{t.transaction_category}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-700">{t.payment_method}</td>
                      <td className="px-4 py-2.5 text-right font-mono text-xs text-slate-900">
                        {t.currency} {formatNumber(t.amount)}
                      </td>
                      <td className="px-4 py-2.5 text-right font-mono text-xs text-slate-600">
                        {t.estimated_amount_usd ? `$${formatNumber(t.estimated_amount_usd)}` : 'Excluded'}
                      </td>
                      <td className="px-4 py-2.5">
                        <StatusBadge status={t.transaction_status} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}

            {dataset === 'customers' && (
              <table className="w-full text-left text-sm">
                <thead className="border-b border-slate-200 bg-slate-50 text-xs text-slate-600">
                  <tr>
                    <th className="px-4 py-3 font-medium">Customer ID</th>
                    <th className="px-4 py-3 font-medium">Name</th>
                    <th className="px-4 py-3 font-medium">Location</th>
                    <th className="px-4 py-3 font-medium">Segment</th>
                    <th className="px-4 py-3 font-medium">Created</th>
                    <th className="px-4 py-3 text-right font-medium">Version</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {(items as unknown as ExplorerCustomerItem[]).map((c) => (
                    <tr
                      key={c.customer_key}
                      onClick={() => void inspectRecord(c as unknown as Record<string, unknown>)}
                      className="cursor-pointer hover:bg-slate-50"
                    >
                      <td className="px-4 py-2.5 font-mono text-xs font-medium text-blue-700">{c.customer_id}</td>
                      <td className="px-4 py-2.5 text-xs font-medium text-slate-800">{c.customer_name}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-600">{c.location}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-700">{c.customer_segment}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-600">{c.customer_creation_date}</td>
                      <td className="px-4 py-2.5 text-right text-xs text-slate-600">v{c.version_number}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}

            {dataset === 'accounts' && (
              <table className="w-full text-left text-sm">
                <thead className="border-b border-slate-200 bg-slate-50 text-xs text-slate-600">
                  <tr>
                    <th className="px-4 py-3 font-medium">Account ID</th>
                    <th className="px-4 py-3 font-medium">Customer ID</th>
                    <th className="px-4 py-3 font-medium">Type</th>
                    <th className="px-4 py-3 font-medium">Currency</th>
                    <th className="px-4 py-3 font-medium">Opened</th>
                    <th className="px-4 py-3 font-medium">Status</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {(items as unknown as ExplorerAccountItem[]).map((a) => (
                    <tr
                      key={a.account_id}
                      onClick={() => void inspectRecord(a as unknown as Record<string, unknown>)}
                      className="cursor-pointer hover:bg-slate-50"
                    >
                      <td className="px-4 py-2.5 font-mono text-xs font-medium text-blue-700">{a.account_id}</td>
                      <td className="px-4 py-2.5 font-mono text-xs text-slate-600">{a.customer_id}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-700">{a.account_type}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-700">{a.currency}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-600">{a.opening_date}</td>
                      <td className="px-4 py-2.5">
                        <StatusBadge status={a.account_status} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}

            {dataset === 'loans' && (
              <table className="w-full text-left text-sm">
                <thead className="border-b border-slate-200 bg-slate-50 text-xs text-slate-600">
                  <tr>
                    <th className="px-4 py-3 font-medium">Loan ID</th>
                    <th className="px-4 py-3 font-medium">Customer ID</th>
                    <th className="px-4 py-3 text-right font-medium">Principal</th>
                    <th className="px-4 py-3 text-right font-medium">Outstanding</th>
                    <th className="px-4 py-3 text-right font-medium">Rate %</th>
                    <th className="px-4 py-3 font-medium">Disbursed</th>
                    <th className="px-4 py-3 font-medium">Status</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {(items as unknown as ExplorerLoanItem[]).map((l) => (
                    <tr
                      key={l.loan_id}
                      onClick={() => void inspectRecord(l as unknown as Record<string, unknown>)}
                      className="cursor-pointer hover:bg-slate-50"
                    >
                      <td className="px-4 py-2.5 font-mono text-xs font-medium text-blue-700">{l.loan_id}</td>
                      <td className="px-4 py-2.5 font-mono text-xs text-slate-600">{l.customer_id}</td>
                      <td className="px-4 py-2.5 text-right font-mono text-xs text-slate-900">
                        {formatNumber(l.principal_amount)}
                      </td>
                      <td className="px-4 py-2.5 text-right font-mono text-xs text-slate-700">
                        {formatNumber(l.outstanding_amount)}
                      </td>
                      <td className="px-4 py-2.5 text-right text-xs text-slate-600">{l.interest_rate}%</td>
                      <td className="px-4 py-2.5 text-xs text-slate-600">{l.disbursement_date}</td>
                      <td className="px-4 py-2.5">
                        <StatusBadge status={l.loan_status} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}

            {dataset === 'sec-filings' && (
              <table className="w-full text-left text-sm">
                <thead className="border-b border-slate-200 bg-slate-50 text-xs text-slate-600">
                  <tr>
                    <th className="px-4 py-3 font-medium">Company (CIK)</th>
                    <th className="px-4 py-3 font-medium">XBRL Concept</th>
                    <th className="px-4 py-3 font-medium">Period End</th>
                    <th className="px-4 py-3 text-right font-medium">Value ($ USD)</th>
                    <th className="px-4 py-3 font-medium">Form / Accession</th>
                    <th className="px-4 py-3 font-medium">Filed Date</th>
                    <th className="px-4 py-3 text-right font-medium">Versions</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {(items as unknown as ExplorerSecFilingItem[]).map((s) => (
                    <tr
                      key={`${s.observation_key}-${s.accn}`}
                      onClick={() => void inspectRecord(s as unknown as Record<string, unknown>)}
                      className="cursor-pointer hover:bg-slate-50"
                    >
                      <td className="px-4 py-2.5 text-xs font-medium text-slate-800">
                        {s.primary_ticker ? `${s.primary_ticker} · ` : ''}
                        {s.entity_name} <span className="font-mono text-slate-500">({s.cik})</span>
                      </td>
                      <td className="px-4 py-2.5 font-mono text-xs text-blue-700">{s.concept}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-600">{s.end_date}</td>
                      <td className="px-4 py-2.5 text-right font-mono text-xs font-semibold text-slate-900">
                        ${formatNumber(s.val_usd)}
                      </td>
                      <td className="px-4 py-2.5 font-mono text-xs text-slate-700">
                        {s.form} · {s.accn}
                      </td>
                      <td className="px-4 py-2.5 text-xs text-slate-600">{s.filed_date}</td>
                      <td className="px-4 py-2.5 text-right text-xs text-slate-600">
                        v{s.observation_version_count}
                        {s.has_restatement_or_comparative && (
                          <span className="ml-1 rounded bg-amber-50 px-1 py-0.5 text-[10px] font-medium text-amber-800">
                            RESTATED/COMP
                          </span>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}

            {dataset === 'fdic-financials' && (
              <table className="w-full text-left text-sm">
                <thead className="border-b border-slate-200 bg-slate-50 text-xs text-slate-600">
                  <tr>
                    <th className="px-4 py-3 font-medium">Institution (CERT)</th>
                    <th className="px-4 py-3 font-medium">Report Date</th>
                    <th className="px-4 py-3 text-right font-medium">Assets ($000s)</th>
                    <th className="px-4 py-3 text-right font-medium">Deposits ($000s)</th>
                    <th className="px-4 py-3 text-right font-medium">Bank Equity EQ ($000s)</th>
                    <th className="px-4 py-3 text-right font-medium">Total Equity EQTOT ($000s)</th>
                    <th className="px-4 py-3 text-right font-medium">Net Income Qtr ($000s)</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {(items as unknown as ExplorerFdicFinancialItem[]).map((f) => (
                    <tr
                      key={f.financial_key}
                      onClick={() => void inspectRecord(f as unknown as Record<string, unknown>)}
                      className="cursor-pointer hover:bg-slate-50"
                    >
                      <td className="px-4 py-2.5 text-xs font-medium text-slate-800">
                        {f.institution_name} <span className="font-mono text-blue-700">({f.cert})</span>
                      </td>
                      <td className="px-4 py-2.5 text-xs text-slate-600">{f.repdte}</td>
                      <td className="px-4 py-2.5 text-right font-mono text-xs text-slate-900">
                        {formatInteger(f.asset_thousands)}
                      </td>
                      <td className="px-4 py-2.5 text-right font-mono text-xs text-slate-700">
                        {f.dep_thousands !== null ? formatInteger(f.dep_thousands) : '—'}
                      </td>
                      <td className="px-4 py-2.5 text-right font-mono text-xs text-slate-700">
                        {f.eq_thousands !== null ? formatInteger(f.eq_thousands) : '—'}
                      </td>
                      <td className="px-4 py-2.5 text-right font-mono text-xs text-slate-700">
                        {f.eqtot_thousands !== null ? formatInteger(f.eqtot_thousands) : '—'}
                      </td>
                      <td className="px-4 py-2.5 text-right font-mono text-xs text-slate-800">
                        {f.netinc_qtr_thousands !== null ? formatInteger(f.netinc_qtr_thousands) : 'NULL (prior qtr absent)'}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}

            {dataset === 'cfpb-complaints' && (
              <table className="w-full text-left text-sm">
                <thead className="border-b border-slate-200 bg-slate-50 text-xs text-slate-600">
                  <tr>
                    <th className="px-4 py-3 font-medium">Complaint ID</th>
                    <th className="px-4 py-3 font-medium">Received Date</th>
                    <th className="px-4 py-3 font-medium">Company</th>
                    <th className="px-4 py-3 font-medium">Product</th>
                    <th className="px-4 py-3 font-medium">Issue</th>
                    <th className="px-4 py-3 font-medium">Response</th>
                    <th className="px-4 py-3 font-medium">Timely</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {(items as unknown as ExplorerCfpbComplaintItem[]).map((c) => (
                    <tr
                      key={c.complaint_id}
                      onClick={() => void inspectRecord(c as unknown as Record<string, unknown>)}
                      className="cursor-pointer hover:bg-slate-50"
                    >
                      <td className="px-4 py-2.5 font-mono text-xs font-medium text-blue-700">{c.complaint_id}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-600">{c.received_date}</td>
                      <td className="px-4 py-2.5 text-xs font-medium text-slate-800">{c.company_name}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-700">{c.product}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-600">{c.issue}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-700">{c.company_response ?? '—'}</td>
                      <td className="px-4 py-2.5 text-xs text-slate-700">{c.timely ?? '—'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
          <PaginationBar
            page={pagination.page}
            totalPages={pagination.total_pages}
            totalItems={pagination.total_items}
            onPageChange={(next) => setPage(next)}
          />
        </Card>
      )}

      <Drawer
        open={selectedRecord !== null}
        title="Record Detail"
        subtitle={`Dataset: ${dataset}`}
        onClose={() => {
          setSelectedRecord(null);
          setCustomerHistory(null);
        }}
      >
        {selectedRecord && (
          <div className="space-y-5">
            <pre className="overflow-x-auto rounded-md bg-slate-900 p-3.5 text-xs text-slate-100">
              {JSON.stringify(selectedRecord, null, 2)}
            </pre>

            {customerHistory && (
              <div>
                <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-500">
                  SCD Type 2 Customer History ({customerHistory.history.length} versions)
                </h3>
                <div className="mt-2 space-y-2">
                  {customerHistory.history.map((v) => (
                    <div key={v.customer_key} className="rounded-md border border-slate-200 p-3 text-xs">
                      <div className="flex items-center justify-between">
                        <span className="font-semibold text-slate-800">Version {v.version_number}</span>
                        <StatusBadge status={v.is_current ? 'ACTIVE' : 'CLOSED'} />
                      </div>
                      <p className="mt-1 text-slate-700">
                        Segment: <span className="font-medium">{v.customer_segment}</span> · Location:{' '}
                        <span className="font-medium">{v.location}</span>
                      </p>
                      <p className="mt-0.5 text-slate-500">
                        Effective: {formatTimestamp(v.effective_from)} →{' '}
                        {v.effective_to ? formatTimestamp(v.effective_to) : 'Current'}
                      </p>
                    </div>
                  ))}
                </div>
              </div>
            )}
          </div>
        )}
      </Drawer>
    </div>
  );
}
