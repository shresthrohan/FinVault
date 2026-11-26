import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import App from '../App';

const OVERVIEW_EST_USD = {
  date_from: null,
  date_to: null,
  currency_context: {
    reporting_mode: 'ESTIMATED_USD_STATIC_FX',
    selected_currency: null,
    volume_unit: 'USD (Est.)',
    volume_label: 'Completed Transaction Volume (Est. USD — Static FX)',
    fx_rate_version: 'STATIC_2025_V1',
    fx_effective_date: '2025-01-01',
    fx_disclaimer: 'Synthetic static reference rate (not real-time FX)',
    fx_excluded_count: 3,
  },
  kpis: {
    completed_transaction_volume: '45210.50',
    transaction_count: 120,
    completed_count: 100,
    failed_count: 10,
    pending_count: 6,
    reversed_count: 4,
    eligible_settlement_count: 110,
    active_customers: 42,
    success_rate: 0.909091,
    failure_rate: 0.090909,
    rate_denominator_definition: 'COMPLETED / (COMPLETED + FAILED)',
    active_customer_definition: 'Distinct customer with >= 1 COMPLETED txn',
  },
  daily_trend: [
    {
      date: '2025-01-01',
      transaction_count: 60,
      completed_count: 50,
      failed_count: 5,
      completed_volume: '20000.00',
      fx_excluded_count: 1,
    },
    {
      date: '2025-01-02',
      transaction_count: 60,
      completed_count: 50,
      failed_count: 5,
      completed_volume: '25210.50',
      fx_excluded_count: 2,
    },
  ],
  category_distribution: [
    { transaction_category: 'MERCHANT_PAYMENT', transaction_count: 50, completed_volume: '25000.00' },
  ],
  currency_breakdown: [
    {
      currency: 'USD',
      completed_count: 60,
      completed_volume_native: '28000.00',
      applied_fx_rate: '1.000000',
      estimated_volume_usd: '28000.00',
    },
    {
      currency: 'EUR',
      completed_count: 40,
      completed_volume_native: '15862.21',
      applied_fx_rate: '1.085000',
      estimated_volume_usd: '17210.50',
    },
  ],
  recent_pipeline_runs: [
    {
      run_id: 'run_20250102_001',
      dag_id: 'finvault_batch_pipeline',
      status: 'PARTIALLY_SUCCEEDED',
      started_at: '2025-01-02T10:00:00Z',
      duration_seconds: 12.4,
      rows_received: 1000,
      rows_accepted: 970,
      rows_rejected: 30,
    },
  ],
  latest_batches: [
    {
      batch_id: 'batch_txn_001',
      source_name: 'transactions',
      status: 'PARTIALLY_SUCCEEDED',
      rows_received: 1000,
      rows_accepted: 970,
      rows_rejected: 30,
      completed_at: '2025-01-02T10:00:12Z',
    },
  ],
  quality_summary: {
    total_rows_checked: 1000,
    total_rows_accepted: 970,
    total_rows_rejected: 30,
    open_issue_count: 30,
    quality_score_pct: 97.0,
    quality_score_formula: 'ROUND(100.0 * rows_accepted / NULLIF(rows_received, 0), 2)',
  },
};

const OVERVIEW_EUR_NATIVE = {
  ...OVERVIEW_EST_USD,
  currency_context: {
    reporting_mode: 'NATIVE_CURRENCY',
    selected_currency: 'EUR',
    volume_unit: 'EUR',
    volume_label: 'Completed Transaction Volume (EUR Native)',
    fx_rate_version: null,
    fx_effective_date: null,
    fx_disclaimer: null,
    fx_excluded_count: 0,
  },
  kpis: {
    ...OVERVIEW_EST_USD.kpis,
    completed_transaction_volume: '15862.21',
  },
};

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

describe('FinVault Dashboard App', () => {
  let fetchMock: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    fetchMock = vi.fn();
    vi.stubGlobal('fetch', fetchMock);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('renders only four primary nav sections and displays FX-aware Overview KPIs', async () => {
    fetchMock.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes('currency=EUR')) return jsonResponse(OVERVIEW_EUR_NATIVE);
      return jsonResponse(OVERVIEW_EST_USD);
    });

    render(<App />);

    const nav = screen.getByRole('navigation', { name: 'Primary Navigation' });
    const navButtons = within(nav).getAllByRole('button');
    expect(navButtons.map((b) => b.textContent?.trim())).toEqual([
      'Overview',
      'Pipelines',
      'Data Quality',
      'Data Explorer',
    ]);

    expect(screen.getByText(/Loading warehouse overview/i)).toBeInTheDocument();
    expect(await screen.findByText(/Completed Transaction Volume \(Est\. USD — Static FX\)/i)).toBeInTheDocument();
    expect(screen.getByText(/\$45,210\.50 \(Est\. USD\)/)).toBeInTheDocument();
    expect(screen.getByText(/Excluded \(missing FX rate\): 3 txns/i)).toBeInTheDocument();
    expect(screen.queryByText(/Revenue/i)).not.toBeInTheDocument();
    expect(screen.queryByText(/Profit/i)).not.toBeInTheDocument();

    // Switching currency selector queries Native Currency mode
    const user = userEvent.setup();
    await user.selectOptions(screen.getByLabelText('Currency Mode'), 'EUR');
    expect(await screen.findByText(/Native Currency Mode \(EUR\)/i)).toBeInTheDocument();
    expect(screen.getByText(/EUR 15,862\.21/)).toBeInTheDocument();
  });

  it('shows error state and retries cleanly when API fails', async () => {
    let calls = 0;
    fetchMock.mockImplementation(async () => {
      calls += 1;
      if (calls === 1) return jsonResponse({ detail: 'Database temporarily unavailable' }, 503);
      return jsonResponse(OVERVIEW_EST_USD);
    });

    render(<App />);
    expect(await screen.findByText(/Database temporarily unavailable/i)).toBeInTheDocument();

    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: 'Retry' }));
    expect(await screen.findByText(/\$45,210\.50 \(Est\. USD\)/)).toBeInTheDocument();
  });

  it('supports Pipelines inspection and honest error handling on Run Pipeline trigger', async () => {
    let triggerShouldFail = true;
    fetchMock.mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.startsWith('/api/dashboard/overview')) return jsonResponse(OVERVIEW_EST_USD);
      if (url.startsWith('/api/pipelines/finvault_batch_pipeline/run') && init?.method === 'POST') {
        if (triggerShouldFail) return jsonResponse({ detail: 'Benchmark files missing' }, 400);
        return jsonResponse({
          run_id: 'run_triggered_001',
          dag_id: 'finvault_batch_pipeline',
          status: 'SUCCEEDED',
          elapsed_seconds: 2.1,
          rows_received: 500,
          rows_accepted: 500,
          rows_rejected: 0,
          error_summary: null,
        });
      }
      if (url === '/api/pipelines/run_20250102_001') {
        return jsonResponse({
          run: {
            run_id: 'run_20250102_001',
            dag_id: 'finvault_batch_pipeline',
            triggered_by: 'manual',
            is_incremental: false,
            status: 'PARTIALLY_SUCCEEDED',
            started_at: '2025-01-02T10:00:00Z',
            completed_at: '2025-01-02T10:00:12Z',
            duration_seconds: 12.4,
            rows_received: 1000,
            rows_accepted: 970,
            rows_rejected: 30,
            error_summary: null,
          },
          tasks: [
            {
              task_run_id: 1,
              task_id: 'check_source_availability',
              attempt: 1,
              status: 'SUCCEEDED',
              started_at: '2025-01-02T10:00:00Z',
              completed_at: '2025-01-02T10:00:01Z',
              duration_seconds: 0.4,
              log_output: 'transactions: file=transactions.csv rows=1000',
            },
          ],
          batches: [],
        });
      }
      if (url.startsWith('/api/pipelines')) {
        return jsonResponse([
          {
            run_id: 'run_20250102_001',
            dag_id: 'finvault_batch_pipeline',
            triggered_by: 'manual',
            is_incremental: false,
            status: 'PARTIALLY_SUCCEEDED',
            started_at: '2025-01-02T10:00:00Z',
            completed_at: '2025-01-02T10:00:12Z',
            duration_seconds: 12.4,
            rows_received: 1000,
            rows_accepted: 970,
            rows_rejected: 30,
            error_summary: null,
          },
        ]);
      }
      return jsonResponse({});
    });

    const user = userEvent.setup();
    render(<App />);

    await user.click(screen.getByRole('button', { name: 'Pipelines' }));
    expect(await screen.findByText('run_20250102_001')).toBeInTheDocument();

    // Trigger failure shows honest error without pretending a run started
    await user.click(screen.getByRole('button', { name: 'Run Pipeline' }));
    await user.click(screen.getByRole('button', { name: /Confirm & Execute/i }));
    expect(await screen.findByText(/Benchmark files missing/i)).toBeInTheDocument();

    // Retry trigger succeeds
    triggerShouldFail = false;
    await user.click(screen.getByRole('button', { name: /Confirm & Execute/i }));
    expect(await screen.findByText(/run_triggered_001 finished with status SUCCEEDED/i)).toBeInTheDocument();

    // Inspect logs drawer
    await user.click(screen.getByRole('button', { name: 'Inspect Logs' }));
    expect(await screen.findByText(/check_source_availability \(attempt 1\)/i)).toBeInTheDocument();
  });

  it('keeps Data Explorer limited to four datasets and loads Customer SCD2 history', async () => {
    fetchMock.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.startsWith('/api/dashboard/overview')) return jsonResponse(OVERVIEW_EST_USD);
      if (url.startsWith('/api/explorer/transactions')) {
        return jsonResponse({
          items: [
            {
              transaction_id: 'TXN-00000001',
              customer_id: 'CUST-000001',
              account_id: 'ACCT-000001',
              transaction_timestamp: '2025-01-01T12:00:00Z',
              amount: '250.00',
              currency: 'EUR',
              applied_fx_rate: '1.085000',
              fx_rate_version: 'STATIC_2025_V1',
              estimated_amount_usd: '271.25',
              transaction_category: 'MERCHANT_PAYMENT',
              payment_method: 'CARD',
              transaction_status: 'COMPLETED',
              merchant_ref: 'MCH-1001',
              is_late_arrival: false,
              batch_id: 'batch_txn_001',
            },
          ],
          pagination: { page: 1, page_size: 25, total_items: 40, total_pages: 2 },
        });
      }
      if (url === '/api/explorer/customers/CUST-000001') {
        const current = {
          customer_key: 'k2',
          customer_id: 'CUST-000001',
          customer_name: 'Ada Lovelace',
          email: 'ada@finvault.test',
          location: 'Berlin, DE',
          customer_segment: 'AFFLUENT',
          customer_creation_date: '2024-01-01',
          effective_from: '2026-01-10T00:00:00Z',
          effective_to: null,
          is_current: true,
          version_number: 2,
        };
        return jsonResponse({
          current,
          history: [
            current,
            {
              ...current,
              customer_key: 'k1',
              location: 'London, UK',
              customer_segment: 'RETAIL',
              effective_from: '2024-01-01T00:00:00Z',
              effective_to: '2026-01-10T00:00:00Z',
              is_current: false,
              version_number: 1,
            },
          ],
        });
      }
      if (url.startsWith('/api/explorer/customers')) {
        return jsonResponse({
          items: [
            {
              customer_key: 'k2',
              customer_id: 'CUST-000001',
              customer_name: 'Ada Lovelace',
              email: 'ada@finvault.test',
              location: 'Berlin, DE',
              customer_segment: 'AFFLUENT',
              customer_creation_date: '2024-01-01',
              effective_from: '2026-01-10T00:00:00Z',
              effective_to: null,
              is_current: true,
              version_number: 2,
            },
          ],
          pagination: { page: 1, page_size: 25, total_items: 1, total_pages: 1 },
        });
      }
      return jsonResponse({ items: [], pagination: { page: 1, page_size: 25, total_items: 0, total_pages: 0 } });
    });

    const user = userEvent.setup();
    render(<App />);

    await user.click(screen.getByRole('button', { name: 'Data Explorer' }));

    const tabsNav = screen.getByRole('navigation', { name: 'Explorer datasets' });
    const tabs = within(tabsNav).getAllByRole('button');
    expect(tabs.map((t) => t.textContent?.trim())).toEqual([
      'Transactions',
      'Customers',
      'Accounts',
      'Loans',
    ]);
    expect(screen.queryByText(/Account Snapshots/i)).not.toBeInTheDocument();

    expect(await screen.findByText('TXN-00000001')).toBeInTheDocument();

    // Pagination triggers page=2 query
    await user.click(screen.getByRole('button', { name: 'Next' }));
    await waitFor(() => {
      expect(fetchMock).toHaveBeenCalledWith(expect.stringContaining('/api/explorer/transactions?sort_dir=desc&page=2'), expect.anything());
    });

    // Switch to Customers tab & inspect SCD2 version history
    await user.click(within(tabsNav).getByRole('button', { name: 'Customers' }));
    const custRow = await screen.findByText('CUST-000001');
    await user.click(custRow);
    expect(await screen.findByText(/SCD Type 2 Customer History \(2 versions\)/i)).toBeInTheDocument();
  });

  it('renders Data Quality summary, empty filtered state, and raw issue drawer', async () => {
    fetchMock.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.startsWith('/api/dashboard/overview')) return jsonResponse(OVERVIEW_EST_USD);
      if (url === '/api/data-quality/summary') {
        return jsonResponse({
          total_rows_checked: 1000,
          total_rows_accepted: 970,
          total_rows_rejected: 30,
          total_duplicates: 5,
          total_null_failures: 8,
          total_format_failures: 7,
          total_domain_or_range_failures: 5,
          total_referential_failures: 5,
          total_late_arrivals: 4,
          quality_score_pct: 97.0,
          quality_score_formula: 'ROUND(100.0 * rows_accepted / NULLIF(rows_received, 0), 2)',
          by_severity: [],
          by_dimension: [],
          by_source: [],
          by_review_status: [],
        });
      }
      if (url.includes('severity=WARNING')) {
        return jsonResponse({ items: [], pagination: { page: 1, page_size: 20, total_items: 0, total_pages: 0 } });
      }
      if (url.startsWith('/api/data-quality/issues/101')) {
        return jsonResponse({
          issue_id: 101,
          batch_id: 'batch_txn_001',
          source_name: 'transactions',
          source_row_number: 12,
          source_record_id: 'TXN-00000012',
          failed_rule_code: 'DQ_INVALID_TYPE',
          failed_rule_name: 'Non-numeric transaction amount',
          quality_dimension: 'VALIDITY',
          explanation: 'amount cannot be parsed as a finite decimal number.',
          severity: 'ERROR',
          detected_at: '2025-01-02T10:00:05Z',
          review_status: 'OPEN',
          raw_record: { transaction_id: 'TXN-00000012', amount: 'N/A' },
          reviewed_at: null,
          review_note: null,
        });
      }
      if (url.startsWith('/api/data-quality/issues')) {
        return jsonResponse({
          items: [
            {
              issue_id: 101,
              batch_id: 'batch_txn_001',
              source_name: 'transactions',
              source_row_number: 12,
              source_record_id: 'TXN-00000012',
              failed_rule_code: 'DQ_INVALID_TYPE',
              failed_rule_name: 'Non-numeric transaction amount',
              quality_dimension: 'VALIDITY',
              explanation: 'amount cannot be parsed as a finite decimal number.',
              severity: 'ERROR',
              detected_at: '2025-01-02T10:00:05Z',
              review_status: 'OPEN',
            },
          ],
          pagination: { page: 1, page_size: 20, total_items: 1, total_pages: 1 },
        });
      }
      return jsonResponse({});
    });

    const user = userEvent.setup();
    render(<App />);
    await user.click(screen.getByRole('button', { name: 'Data Quality' }));

    expect(await screen.findByText('DQ_INVALID_TYPE')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'View Raw' }));
    expect(await screen.findByText(/Original Raw Record \(Read-Only\)/i)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Close detail panel' }));

    await user.selectOptions(screen.getByLabelText('Filter Severity'), 'WARNING');
    expect(await screen.findByText(/No Quarantined Issues Match Filters/i)).toBeInTheDocument();
  });

  it('displays REAL PUBLIC vs SYNTHETIC DEMO badges, source freshness inventory, and public Explorer datasets', async () => {
    const overviewWithSources = {
      ...OVERVIEW_EST_USD,
      sources_status: [
        {
          source_name: 'sec_companyfacts',
          display_name: 'SEC EDGAR XBRL Company Facts',
          provider: 'U.S. Securities and Exchange Commission (EDGAR)',
          data_origin: 'REAL_PUBLIC',
          source_type: 'PUBLIC_API',
          refresh_cadence: 'Quarterly / Annual 10-Q & 10-K filings',
          license_summary: 'U.S. Government Public Domain',
          bronze_table: 'bronze.sec_companyfacts',
          silver_table: 'silver.sec_company_facts',
          gold_model: 'gold.fact_sec_filing_observations',
          explorer_supported: true,
          last_successful_batch_id: 'batch_sec_001',
          last_successful_ingested_at: '2026-11-26T20:00:00Z',
          silver_row_count: 1420,
          gold_row_count: 1420,
        },
        {
          source_name: 'transactions',
          display_name: 'Synthetic Payment & Ledger Transactions',
          provider: 'FinVault Deterministic Synthetic Generator',
          data_origin: 'SYNTHETIC_DEMO',
          source_type: 'SYNTHETIC_CSV',
          refresh_cadence: 'On-demand batch',
          license_summary: 'Internal synthetic dataset',
          bronze_table: 'bronze.transactions',
          silver_table: 'silver.transactions',
          gold_model: 'gold.fact_transactions',
          explorer_supported: true,
          last_successful_batch_id: 'batch_txn_001',
          last_successful_ingested_at: '2025-01-02T10:00:12Z',
          silver_row_count: 970,
          gold_row_count: 970,
        },
      ],
    };

    fetchMock.mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.startsWith('/api/dashboard/overview')) return jsonResponse(overviewWithSources);
      if (url.startsWith('/api/analytics/public-overview')) {
        return jsonResponse({
          data_origin: 'REAL_PUBLIC',
          sec_companies_count: 10,
          sec_observations_count: 1420,
          sec_canonical_facts_count: 860,
          fdic_institutions_count: 3,
          fdic_financials_count: 36,
          cfpb_complaints_count: 150,
          cfpb_timely_rate_pct: 98.5,
          sec_latest_annual_filings: [
            {
              cik: '0000320193',
              entity_name: 'Apple Inc.',
              primary_ticker: 'AAPL',
              primary_exchange: 'Nasdaq',
              sector_classification: 'TECHNOLOGY',
              is_bank_or_financial: false,
              period_type: 'ANNUAL',
              period_end_date: '2024-09-28',
              revenue_usd: '391035000000.00',
              revenue_concept: 'RevenueFromContractWithCustomerExcludingAssessedTax',
              operating_income_usd: '123216000000.00',
              noninterest_expense_usd: null,
              net_income_usd: '93736000000.00',
              total_assets_usd: '364980000000.00',
              total_liabilities_usd: '308030000000.00',
              liabilities_and_equity_usd: '364980000000.00',
              stockholders_equity_usd: '56950000000.00',
              operating_cash_flow_usd: '118254000000.00',
              latest_accn: '0000320193-24-000106',
              latest_filed_date: '2024-11-01',
              latest_form: '10-K',
              has_restatement_or_comparative: false,
              data_origin: 'REAL_PUBLIC',
            },
          ],
          fdic_quarterly_series: [],
          fdic_top_institutions: [],
          cfpb_monthly_trends: [],
          cfpb_top_products: [],
          cfpb_top_companies: [],
        });
      }
      if (url.startsWith('/api/explorer/sec-filings')) {
        return jsonResponse({
          view_mode: 'canonical',
          items: [
            {
              observation_key: 'obs_aapl_1',
              cik: '0000320193',
              entity_name: 'Apple Inc.',
              primary_ticker: 'AAPL',
              taxonomy: 'us-gaap',
              concept: 'NetIncomeLoss',
              concept_label: 'Net Income',
              unit: 'USD',
              is_instant: false,
              start_date: '2023-10-01',
              period_start_date_key: '2023-10-01',
              end_date: '2024-09-28',
              period_days: 363,
              val_usd: '93736000000.00',
              accn: '0000320193-24-000106',
              filed_date: '2024-11-01',
              form: '10-K',
              fy: 2024,
              fp: 'FY',
              frame: 'CY2024',
              is_canonical: true,
              observation_version_count: 2,
              has_restatement_or_comparative: true,
              batch_id: 'batch_sec_001',
              data_origin: 'REAL_PUBLIC',
            },
          ],
          pagination: { page: 1, page_size: 25, total_items: 1, total_pages: 1 },
        });
      }
      return jsonResponse({ items: [], pagination: { page: 1, page_size: 25, total_items: 0, total_pages: 0 } });
    });

    const user = userEvent.setup();
    render(<App />);

    // Verify source freshness table renders on Overview with REAL PUBLIC and SYNTHETIC DEMO badges
    expect(await screen.findByText(/Warehouse Data Sources & Freshness Inventory/i)).toBeInTheDocument();
    expect(screen.getByText('sec_companyfacts')).toBeInTheDocument();
    expect(screen.getAllByText('REAL PUBLIC').length).toBeGreaterThanOrEqual(1);
    expect(screen.getAllByText('SYNTHETIC DEMO').length).toBeGreaterThanOrEqual(1);

    // Switch Overview mode to Real Public Data
    await user.click(screen.getByRole('button', { name: /Real Public Data \(SEC · FDIC · CFPB\)/i }));
    expect(await screen.findByText(/10 Filers/i)).toBeInTheDocument();
    expect(screen.getByText(/AAPL · Apple Inc\./i)).toBeInTheDocument();

    // Navigate to Data Explorer and switch to Real Public Datasets
    await user.click(screen.getByRole('button', { name: 'Data Explorer' }));
    await user.click(screen.getByRole('button', { name: /Real Public Datasets/i }));

    const tabsNav = screen.getByRole('navigation', { name: 'Explorer datasets' });
    const publicTabs = within(tabsNav).getAllByRole('button');
    expect(publicTabs.map((t) => t.textContent?.trim())).toEqual([
      'SEC Filings',
      'FDIC Financials',
      'CFPB Complaints',
    ]);
    expect(await screen.findByText('NetIncomeLoss')).toBeInTheDocument();
    expect(screen.getByText(/RESTATED\/COMP/i)).toBeInTheDocument();
  });
});
