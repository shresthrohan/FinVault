import type {
  DashboardOverviewResponse,
  DataQualitySummaryResponse,
  ExplorerAccountItem,
  ExplorerCfpbComplaintItem,
  ExplorerCustomerDetailResponse,
  ExplorerCustomerItem,
  ExplorerFdicFinancialItem,
  ExplorerLoanItem,
  ExplorerSecFilingsResponse,
  ExplorerTransactionItem,
  PaginatedResponse,
  PipelineRunDetailResponse,
  PipelineRunListItem,
  PipelineRunTriggerRequest,
  PipelineRunTriggerResponse,
  PublicFinancialOverviewResponse,
  QualityIssueDetailResponse,
  QualityIssueListResponse,
} from '../types/api';

function buildQuery(params: Record<string, string | number | boolean | undefined | null>): string {
  const qs = new URLSearchParams();
  for (const [key, val] of Object.entries(params)) {
    if (val !== undefined && val !== null && val !== '') {
      qs.set(key, String(val));
    }
  }
  const encoded = qs.toString();
  return encoded ? `?${encoded}` : '';
}

async function fetchJson<T>(url: string, init?: RequestInit): Promise<T> {
  const resp = await fetch(url, {
    headers: { 'Content-Type': 'application/json', ...(init?.headers ?? {}) },
    ...init,
  });
  if (!resp.ok) {
    let message = `Request failed (${resp.status})`;
    try {
      const errBody = await resp.json();
      if (errBody?.detail) {
        message = typeof errBody.detail === 'string' ? errBody.detail : JSON.stringify(errBody.detail);
      }
    } catch {
      // Ignore non-JSON error body
    }
    throw new Error(message);
  }
  return resp.json() as Promise<T>;
}

export const apiClient = {
  getOverview(params: { date_from?: string; date_to?: string; currency?: string }): Promise<DashboardOverviewResponse> {
    return fetchJson(`/api/dashboard/overview${buildQuery(params)}`);
  },

  getPublicOverview(): Promise<PublicFinancialOverviewResponse> {
    return fetchJson('/api/analytics/public-overview');
  },

  listPipelines(params?: { limit?: number; status?: string; data_origin?: string }): Promise<PipelineRunListItem[]> {
    return fetchJson(`/api/pipelines${buildQuery(params ?? {})}`);
  },

  getPipelineDetail(runId: string): Promise<PipelineRunDetailResponse> {
    return fetchJson(`/api/pipelines/${encodeURIComponent(runId)}`);
  },

  triggerPipeline(
    payload: PipelineRunTriggerRequest,
    pipelineId = 'finvault_batch_pipeline'
  ): Promise<PipelineRunTriggerResponse> {
    return fetchJson(`/api/pipelines/${encodeURIComponent(pipelineId)}/run`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  },

  getQualitySummary(): Promise<DataQualitySummaryResponse> {
    return fetchJson('/api/data-quality/summary');
  },

  listQualityIssues(params: {
    source_name?: string;
    data_origin?: string;
    severity?: string;
    review_status?: string;
    search?: string;
    page?: number;
    page_size?: number;
  }): Promise<QualityIssueListResponse> {
    return fetchJson(`/api/data-quality/issues${buildQuery(params)}`);
  },

  getQualityIssueDetail(issueId: number): Promise<QualityIssueDetailResponse> {
    return fetchJson(`/api/data-quality/issues/${issueId}`);
  },

  updateQualityIssueStatus(
    issueId: number,
    review_status: 'OPEN' | 'REVIEWED' | 'RESOLVED' | 'IGNORED',
    review_note?: string
  ): Promise<QualityIssueDetailResponse> {
    return fetchJson(`/api/data-quality/issues/${issueId}`, {
      method: 'PATCH',
      body: JSON.stringify({ review_status, review_note }),
    });
  },

  listExplorerTransactions(
    params: Record<string, string | number | undefined>
  ): Promise<PaginatedResponse<ExplorerTransactionItem>> {
    return fetchJson(`/api/explorer/transactions${buildQuery(params)}`);
  },

  listExplorerCustomers(
    params: Record<string, string | number | boolean | undefined>
  ): Promise<PaginatedResponse<ExplorerCustomerItem>> {
    return fetchJson(`/api/explorer/customers${buildQuery(params)}`);
  },

  getExplorerCustomerDetail(customerId: string): Promise<ExplorerCustomerDetailResponse> {
    return fetchJson(`/api/explorer/customers/${encodeURIComponent(customerId)}`);
  },

  listExplorerAccounts(
    params: Record<string, string | number | undefined>
  ): Promise<PaginatedResponse<ExplorerAccountItem>> {
    return fetchJson(`/api/explorer/accounts${buildQuery(params)}`);
  },

  listExplorerLoans(
    params: Record<string, string | number | undefined>
  ): Promise<PaginatedResponse<ExplorerLoanItem>> {
    return fetchJson(`/api/explorer/loans${buildQuery(params)}`);
  },

  listExplorerSecFilings(
    params: Record<string, string | number | undefined>
  ): Promise<ExplorerSecFilingsResponse> {
    return fetchJson(`/api/explorer/sec-filings${buildQuery(params)}`);
  },

  listExplorerFdicFinancials(
    params: Record<string, string | number | undefined>
  ): Promise<PaginatedResponse<ExplorerFdicFinancialItem>> {
    return fetchJson(`/api/explorer/fdic-financials${buildQuery(params)}`);
  },

  listExplorerCfpbComplaints(
    params: Record<string, string | number | undefined>
  ): Promise<PaginatedResponse<ExplorerCfpbComplaintItem>> {
    return fetchJson(`/api/explorer/cfpb-complaints${buildQuery(params)}`);
  },

  getExplorerCsvUrl(
    dataset:
      | 'transactions'
      | 'customers'
      | 'accounts'
      | 'loans'
      | 'sec-filings'
      | 'fdic-financials'
      | 'cfpb-complaints',
    params: Record<string, string | number | boolean | undefined>
  ): string {
    return `/api/explorer/${dataset}${buildQuery({ ...params, export: 'csv' })}`;
  },
};
