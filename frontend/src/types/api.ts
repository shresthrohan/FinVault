export type CurrencyMode = 'NATIVE_CURRENCY' | 'ESTIMATED_USD_STATIC_FX';
export type DataOrigin = 'REAL_PUBLIC' | 'SYNTHETIC_DEMO';

export interface CurrencyReportingContext {
  reporting_mode: CurrencyMode;
  selected_currency: string | null;
  volume_unit: string;
  volume_label: string;
  fx_rate_version: string | null;
  fx_effective_date: string | null;
  fx_disclaimer: string | null;
  fx_excluded_count: number;
}

export interface PaginationMeta {
  page: number;
  page_size: number;
  total_items: number;
  total_pages: number;
}

export interface OverviewKpis {
  completed_transaction_volume: string;
  transaction_count: number;
  completed_count: number;
  failed_count: number;
  pending_count: number;
  reversed_count: number;
  eligible_settlement_count: number;
  active_customers: number;
  success_rate: number;
  failure_rate: number;
  rate_denominator_definition: string;
  active_customer_definition: string;
}

export interface DailyTrendPoint {
  date: string;
  transaction_count: number;
  completed_count: number;
  failed_count: number;
  completed_volume: string;
  fx_excluded_count: number;
}

export interface CategoryBreakdownPoint {
  transaction_category: string;
  transaction_count: number;
  completed_volume: string;
}

export interface CurrencyNativeBreakdown {
  currency: string;
  completed_count: number;
  completed_volume_native: string;
  applied_fx_rate: string | null;
  estimated_volume_usd: string | null;
}

export interface OverviewPipelineSummary {
  run_id: string;
  dag_id: string;
  data_origin?: DataOrigin;
  status: string;
  started_at: string;
  duration_seconds: number | null;
  rows_received: number;
  rows_accepted: number;
  rows_rejected: number;
  rows_inserted?: number;
  rows_updated?: number;
}

export interface OverviewBatchStatus {
  batch_id: string;
  source_name: string;
  data_origin?: DataOrigin;
  status: string;
  rows_fetched?: number;
  rows_received: number;
  rows_accepted: number;
  rows_rejected: number;
  rows_inserted?: number;
  rows_updated?: number;
  completed_at: string | null;
}

export interface SourceRegistryStatus {
  source_name: string;
  display_name: string;
  provider: string;
  data_origin: DataOrigin;
  source_type: string;
  refresh_cadence: string;
  license_summary: string;
  bronze_table: string;
  silver_table: string;
  gold_model: string;
  explorer_supported: boolean;
  last_successful_batch_id: string | null;
  last_successful_ingested_at: string | null;
  silver_row_count: number;
  gold_row_count: number;
}

export interface OverviewQualitySummary {
  total_rows_checked: number;
  total_rows_accepted: number;
  total_rows_rejected: number;
  open_issue_count: number;
  quality_score_pct: number;
  quality_score_formula: string;
}

export interface DashboardOverviewResponse {
  date_from: string | null;
  date_to: string | null;
  currency_context: CurrencyReportingContext;
  kpis: OverviewKpis;
  daily_trend: DailyTrendPoint[];
  category_distribution: CategoryBreakdownPoint[];
  currency_breakdown: CurrencyNativeBreakdown[];
  recent_pipeline_runs: OverviewPipelineSummary[];
  latest_batches: OverviewBatchStatus[];
  sources_status?: SourceRegistryStatus[];
  quality_summary: OverviewQualitySummary;
}

export interface SecCompanySummaryRow {
  cik: string;
  entity_name: string;
  primary_ticker: string | null;
  primary_exchange: string | null;
  sector_classification: string;
  is_bank_or_financial: boolean;
  period_type: string;
  period_end_date: string;
  revenue_usd: string | null;
  revenue_concept: string | null;
  operating_income_usd: string | null;
  noninterest_expense_usd: string | null;
  net_income_usd: string | null;
  total_assets_usd: string | null;
  total_liabilities_usd: string | null;
  liabilities_and_equity_usd: string | null;
  stockholders_equity_usd: string | null;
  operating_cash_flow_usd: string | null;
  latest_accn: string | null;
  latest_filed_date: string | null;
  latest_form: string | null;
  has_restatement_or_comparative: boolean;
  data_origin: DataOrigin;
}

export interface FdicQuarterlySummaryRow {
  repdte: string;
  rep_year: number;
  rep_quarter: number;
  reporting_institutions_count: number;
  total_assets_thousands: number;
  total_assets_usd: string;
  total_deposits_thousands: number | null;
  total_deposits_usd: string | null;
  total_bank_equity_eq_thousands: number | null;
  total_bank_equity_eq_usd: string | null;
  total_equity_eqtot_thousands: number | null;
  total_equity_eqtot_usd: string | null;
  total_netinc_ytd_thousands: number | null;
  total_netinc_ytd_usd: string | null;
  total_netinc_qtr_thousands: number | null;
  total_netinc_qtr_usd: string | null;
  institutions_with_derived_qtr_income: number;
  avg_roa_pct: string | null;
  avg_roe_pct: string | null;
  avg_nim_pct: string | null;
  avg_cet1_ratio_pct: string | null;
  data_origin: DataOrigin;
}

export interface FdicTopBankRow {
  cert: number;
  institution_name: string;
  city: string | null;
  state_code: string | null;
  repdte: string;
  asset_thousands: number;
  asset_usd: string;
  dep_thousands: number | null;
  dep_usd: string | null;
  eq_thousands: number | null;
  eq_usd: string | null;
  eqtot_thousands: number | null;
  eqtot_usd: string | null;
  netinc_ytd_thousands: number | null;
  netinc_ytd_usd: string | null;
  netinc_qtr_thousands: number | null;
  netinc_qtr_usd: string | null;
  roa_pct: string | null;
  cet1_ratio_pct: string | null;
  data_origin: DataOrigin;
}

export interface CfpbMonthlyTrendPoint {
  complaint_month: string;
  total_complaints: number;
  timely_response_count: number;
  monetary_relief_count: number;
  in_progress_count: number;
  timely_response_rate_pct: number;
}

export interface CfpbTopCategoryPoint {
  label: string;
  total_complaints: number;
  timely_response_rate_pct: number;
}

export interface PublicFinancialOverviewResponse {
  data_origin: DataOrigin;
  sec_companies_count: number;
  sec_observations_count: number;
  sec_canonical_facts_count: number;
  fdic_institutions_count: number;
  fdic_financials_count: number;
  cfpb_complaints_count: number;
  cfpb_timely_rate_pct: number;
  sec_latest_annual_filings: SecCompanySummaryRow[];
  fdic_quarterly_series: FdicQuarterlySummaryRow[];
  fdic_top_institutions: FdicTopBankRow[];
  cfpb_monthly_trends: CfpbMonthlyTrendPoint[];
  cfpb_top_products: CfpbTopCategoryPoint[];
  cfpb_top_companies: CfpbTopCategoryPoint[];
}

export interface PipelineRunListItem {
  run_id: string;
  dag_id: string;
  data_origin?: DataOrigin;
  triggered_by: string;
  is_incremental: boolean;
  status: string;
  started_at: string;
  completed_at: string | null;
  duration_seconds: number | null;
  rows_received: number;
  rows_accepted: number;
  rows_rejected: number;
  rows_inserted?: number;
  rows_updated?: number;
  error_summary: string | null;
}

export interface PipelineTaskDetail {
  task_run_id: number;
  task_id: string;
  attempt: number;
  status: string;
  started_at: string;
  completed_at: string | null;
  duration_seconds: number | null;
  log_output: string;
}

export interface PipelineBatchDetail {
  batch_id: string;
  source_name: string;
  data_origin?: DataOrigin;
  source_filename: string;
  source_endpoint?: string | null;
  status: string;
  rows_fetched?: number;
  rows_received: number;
  rows_loaded: number;
  rows_accepted: number;
  rows_rejected: number;
  rows_inserted?: number;
  rows_updated?: number;
  rows_unchanged?: number;
  duplicate_count: number;
  late_arrival_count: number;
}

export interface PipelineRunDetailResponse {
  run: PipelineRunListItem;
  tasks: PipelineTaskDetail[];
  batches: PipelineBatchDetail[];
}

export interface PipelineRunTriggerRequest {
  dataset_profile?: 'small' | 'dev' | 'benchmark';
  incremental: boolean;
  full_refresh_gold: boolean;
  force?: boolean;
  options?: Record<string, unknown>;
}

export interface PipelineRunTriggerResponse {
  run_id: string;
  dag_id: string;
  data_origin?: DataOrigin;
  status: string;
  elapsed_seconds: number;
  rows_fetched?: number;
  rows_received: number;
  rows_accepted: number;
  rows_rejected: number;
  rows_inserted?: number;
  rows_updated?: number;
  rows_unchanged?: number;
  error_summary: string | null;
}

export interface QualityCategoryCount {
  key: string;
  count: number;
}

export interface DataQualitySummaryResponse {
  total_rows_checked: number;
  total_rows_accepted: number;
  total_rows_rejected: number;
  total_duplicates: number;
  total_null_failures: number;
  total_format_failures: number;
  total_domain_or_range_failures: number;
  total_referential_failures: number;
  total_late_arrivals: number;
  quality_score_pct: number;
  quality_score_formula: string;
  by_severity: QualityCategoryCount[];
  by_dimension: QualityCategoryCount[];
  by_source: QualityCategoryCount[];
  by_review_status: QualityCategoryCount[];
  by_origin?: QualityCategoryCount[];
}

export interface QualityIssueListItem {
  issue_id: number;
  batch_id: string;
  source_name: string;
  data_origin?: DataOrigin;
  source_row_number: number;
  source_record_id: string | null;
  failed_rule_code: string;
  failed_rule_name: string;
  quality_dimension: string;
  explanation: string;
  severity: string;
  detected_at: string;
  review_status: string;
}

export interface QualityIssueDetailResponse extends QualityIssueListItem {
  raw_record: Record<string, unknown>;
  reviewed_at: string | null;
  review_note: string | null;
}

export interface QualityIssueListResponse {
  items: QualityIssueListItem[];
  pagination: PaginationMeta;
}

export interface ExplorerTransactionItem {
  transaction_id: string;
  customer_id: string;
  account_id: string;
  transaction_timestamp: string;
  amount: string;
  currency: string;
  applied_fx_rate: string | null;
  fx_rate_version: string | null;
  estimated_amount_usd: string | null;
  transaction_category: string;
  payment_method: string;
  transaction_status: string;
  merchant_ref: string | null;
  is_late_arrival: boolean;
  batch_id: string;
  data_origin?: DataOrigin;
}

export interface ExplorerCustomerItem {
  customer_key: string;
  customer_id: string;
  customer_name: string;
  email: string | null;
  location: string;
  customer_segment: string;
  customer_creation_date: string;
  effective_from: string;
  effective_to: string | null;
  is_current: boolean;
  version_number: number;
  data_origin?: DataOrigin;
}

export interface ExplorerCustomerDetailResponse {
  current: ExplorerCustomerItem;
  history: ExplorerCustomerItem[];
}

export interface ExplorerAccountItem {
  account_id: string;
  customer_id: string;
  account_type: string;
  account_status: string;
  opening_date: string;
  currency: string;
  batch_id: string;
  data_origin?: DataOrigin;
}

export interface ExplorerLoanItem {
  loan_id: string;
  customer_id: string;
  principal_amount: string;
  outstanding_amount: string;
  interest_rate: string;
  loan_status: string;
  disbursement_date: string;
  maturity_date: string | null;
  batch_id: string;
  data_origin?: DataOrigin;
}

export interface ExplorerSecFilingItem {
  observation_key: string;
  cik: string;
  entity_name: string;
  primary_ticker: string | null;
  taxonomy: string;
  concept: string;
  concept_label: string | null;
  unit: string;
  is_instant: boolean;
  start_date: string | null;
  period_start_date_key: string;
  end_date: string;
  period_days: number | null;
  val_usd: string;
  accn: string;
  filed_date: string;
  form: string;
  fy: number | null;
  fp: string | null;
  frame: string | null;
  is_canonical: boolean;
  observation_version_count: number;
  has_restatement_or_comparative: boolean;
  batch_id: string;
  data_origin: DataOrigin;
}

export interface ExplorerSecFilingsResponse {
  view_mode: 'canonical' | 'observations';
  items: ExplorerSecFilingItem[];
  pagination: PaginationMeta;
}

export interface ExplorerFdicFinancialItem {
  financial_key: string;
  cert: number;
  rssdid: number | null;
  institution_name: string;
  city: string | null;
  state_code: string | null;
  is_active: boolean;
  bank_class: string | null;
  repdte: string;
  rep_year: number;
  rep_quarter: number;
  asset_thousands: number;
  asset_usd: string;
  dep_thousands: number | null;
  dep_usd: string | null;
  liab_thousands: number | null;
  liab_usd: string | null;
  eq_thousands: number | null;
  eq_usd: string | null;
  eqtot_thousands: number | null;
  eqtot_usd: string | null;
  lnlsnet_thousands: number | null;
  lnlsnet_usd: string | null;
  netinc_ytd_thousands: number | null;
  netinc_ytd_usd: string | null;
  netinc_qtr_thousands: number | null;
  netinc_qtr_usd: string | null;
  intinc_ytd_thousands: number | null;
  intinc_qtr_thousands: number | null;
  eintexp_ytd_thousands: number | null;
  eintexp_qtr_thousands: number | null;
  roa_pct: string | null;
  roe_pct: string | null;
  nim_pct: string | null;
  cet1_ratio_pct: string | null;
  tier1_leverage_ratio_pct: string | null;
  full_time_employees: number | null;
  domestic_offices: number | null;
  batch_id: string;
  data_origin: DataOrigin;
}

export interface ExplorerCfpbComplaintItem {
  complaint_id: string;
  date_received: string;
  received_date: string;
  date_sent_to_company: string | null;
  days_to_send_to_company: number | null;
  company_name: string;
  product: string;
  sub_product: string | null;
  issue: string;
  sub_issue: string | null;
  state: string | null;
  zip_code: string | null;
  tags: string | null;
  submitted_via: string | null;
  company_response: string | null;
  company_public_response: string | null;
  timely: string | null;
  is_timely: boolean | null;
  consumer_consent_provided: string | null;
  consumer_disputed: string | null;
  has_narrative: boolean;
  is_closed: boolean;
  is_monetary_relief: boolean;
  is_in_progress: boolean;
  is_late_arrival: boolean;
  batch_id: string;
  data_origin: DataOrigin;
}

export interface PaginatedResponse<T> {
  items: T[];
  pagination: PaginationMeta;
}
