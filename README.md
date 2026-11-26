



# FinVault

A batch financial data warehouse that turns real U.S. government financial data into clean, tested, query-ready star schemas.

https://github.com/user-attachments/assets/a57584be-4157-4eba-af8f-1a1758928def

FinVault ingests public company filings from the **SEC**, bank Call Reports from the **FDIC** and consumer complaints from the **CFPB**, alongside a clearly labelled synthetic banking ledger. Every record moves through an immutable Bronze layer, a validated Silver layer with a quarantine for bad rows, and dbt-modelled Gold marts. A FastAPI backend and a React console expose pipeline health, data quality and the curated data.

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![dbt](https://img.shields.io/badge/dbt_Core-1.9-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow-DAGs-017CEE?logo=apacheairflow&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688?logo=fastapi&logoColor=white)
![React](https://img.shields.io/badge/React-18_+_TypeScript-61DAFB?logo=react&logoColor=black)

## Why FinVault?

Most portfolio warehouses load fake CSVs into one flat table. Real financial data is messier, and FinVault is built around that mess:

- **Real data, honestly labelled:** SEC, FDIC and CFPB records are tagged `REAL_PUBLIC`; the synthetic ledger is tagged `SYNTHETIC_DEMO`. The two are never mixed in one fact table, and every API response and UI card carries its label.
- **Correct financial semantics:** SEC restatements keep their full history, FDIC values keep their native `$000s` units, and quarterly income is only derived from year-to-date figures when the prior quarter actually exists.
- **Safe to re-run:** loads are idempotent, bad rows are quarantined with the rule that rejected them, and watermarks only move forward after dbt tests pass.
- **Keyless:** all three public APIs are free and need no API key.

## How It Works

1. **Fetch:** a rate-limited HTTP client pulls from each API, following redirects, honouring `Retry-After` and retrying with exponential backoff on `429` and `5xx` responses.
2. **Bronze:** the raw payload is stored untouched as JSONB, tied to an ingestion batch.
3. **Validate:** per-source rules check every record. Valid rows continue; rows that fail are written to `quarantine.validation_issues` with the rule and reason.
4. **Silver:** valid rows are upserted with a record hash, so each row is counted as inserted, updated or unchanged.
5. **Gold:** dbt builds dimensions, facts and reporting marts, then runs integrity tests.
6. **Commit:** only when dbt tests pass does the source watermark advance. A failed run can be re-run safely.

### Architecture

![FinVault architecture](docs/diagrams/architecture.svg)

### Pipeline run

![One pipeline run](docs/diagrams/pipeline.svg)

Both diagrams are editable: open the `.excalidraw` files in [`docs/diagrams`](docs/diagrams) at [excalidraw.com](https://excalidraw.com).

## Data Sources

| Source | What FinVault pulls | Refresh | Notable handling |
|---|---|---|---|
| **SEC EDGAR** (`data.sec.gov`) | Company submissions and XBRL financial facts (revenue, net income, assets, liabilities, equity, cash flow) | Daily DAG | Keeps every filing observation, including `10-K/A` and `10-Q/A` restatements, plus a separate canonical "latest value" table |
| **FDIC BankFind** (`api.fdic.gov`) | Insured institutions and quarterly Call Report financials | Weekly DAG | Stores native `$000s` and scaled USD; keeps `EQ` and `EQTOT` separate; derives quarterly income from YTD only when the prior quarter exists |
| **CFPB Complaints** (`consumerfinance.gov`) | Consumer financial complaints: company, product, issue, response | Daily DAG | Deterministic `search_after` cursor pagination; opaque string complaint IDs; optional fields stay nullable |
| **Synthetic ledger** (`scripts/generate_data.py`) | Customers, accounts, transactions, loans, balance snapshots | On demand | Seeded and reproducible, with deliberately injected data-quality issues to exercise the quarantine |

All three public datasets are U.S. government public domain (CFPB is CC0). The SEC requires a descriptive `User-Agent` with a contact address; set it in `.env` before running.

## Quick Start

### Prerequisites

| Tool | Version |
|---|---|
| Docker + Docker Compose | Docker Desktop 4.x or Docker Engine 24+ |
| Python | 3.12 |
| Node.js | 22 |
| Git | any recent version |

### 1. Clone and configure

```bash
git clone https://github.com/shresthrohan/FinVault.git
cd FinVault
cp .env.example .env
```

Open `.env` and change:

- `POSTGRES_PASSWORD`: any local password.
- `FINVAULT_SEC_USER_AGENT`: your app name and a contact email, for example `"FinVault/1.0 (you@example.com)"`. The SEC blocks requests without one.

### 2. Start PostgreSQL

```bash
docker compose up -d postgres
```

PostgreSQL listens on host port **5433**, so it does not clash with a local install on 5432. The SQL in `warehouse/sql/init/` creates all schemas automatically on first start.

### 3. Install Python dependencies

macOS / Linux:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Windows (PowerShell):

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 4. Load data

Real public data (SEC + FDIC + CFPB):

```bash
python scripts/run_public_ingestion.py --source all
```

Synthetic banking ledger:

```bash
python scripts/generate_data.py --profile dev --seed 42 --output-dir data/generated/dev --include-incremental
python -c "from orchestration.pipeline_tasks import run_pipeline; print(run_pipeline('data/generated/dev', full_refresh_gold=True))"
```

Each command runs the full Bronze → Silver → dbt → test → watermark sequence.

### 5. Start the API and UI

```bash
# Terminal 1: API on http://127.0.0.1:8001 (docs at /docs)
uvicorn backend.app.main:app --host 127.0.0.1 --port 8001

# Terminal 2: UI on http://127.0.0.1:5173
cd frontend
npm install
npm run dev
```

Open **http://127.0.0.1:5173**.

### Alternative: run everything in Docker

```bash
docker compose --profile app up -d --build           # PostgreSQL + API + UI
docker compose --profile full up -d --build          # ... plus Airflow
```

| Service | URL |
|---|---|
| UI | http://localhost:5173 |
| API docs | http://localhost:8000/docs |
| Airflow | http://localhost:8080 (login from `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`) |

Stop with `docker compose down`; add `-v` to also delete the database volume.

## Usage

### Ingestion options

```bash
# SEC: specific companies by 10-digit CIK (Apple, JPMorgan Chase)
python scripts/run_public_ingestion.py --source sec_edgar --ciks 0000320193,0000019617

# FDIC: specific banks by certificate number, from a start report date
python scripts/run_public_ingestion.py --source fdic --certs 628,3510,7213 --fdic-start-repdte 20240101

# CFPB: cap the record count and look-back window
python scripts/run_public_ingestion.py --source cfpb --cfpb-max-records 250 --cfpb-initial-days 30
```

Defaults for companies, start dates and record caps live in `.env` (`FINVAULT_SEC_CIKS`, `FINVAULT_FDIC_START_REPDTE`, `FINVAULT_CFPB_MAX_RECORDS`).

### Airflow DAGs

| DAG | Schedule | Source |
|---|---|---|
| `finvault_sec_edgar_pipeline` | `@daily` | SEC EDGAR |
| `finvault_fdic_pipeline` | `@weekly` | FDIC BankFind |
| `finvault_cfpb_pipeline` | `@daily` | CFPB complaints |
| `finvault_batch_pipeline` | manual | Synthetic ledger |

### The console

| Page | What it shows |
|---|---|
| **Overview** | KPIs, source freshness inventory, and a toggle between real public data and the synthetic ledger (native or estimated-USD amounts) |
| **Pipelines** | Run history, stage durations, inserted / updated / unchanged counts, task logs, and one-click triggers for all four pipelines |
| **Data Quality** | Quarantined rows with the failing rule, the untouched raw payload, and `REVIEWED` / `RESOLVED` triage |
| **Data Explorer** | Filter, sort and export SEC filings, FDIC financials, CFPB complaints, customers (with SCD2 history), accounts, transactions and loans |

### API

Full interactive docs are at `/docs`. Main route groups:

| Prefix | Purpose |
|---|---|
| `/api/health` | Liveness and database check |
| `/api/dashboard` | Overview KPIs |
| `/api/analytics` | Transaction, customer, payment, loan and public-data analytics |
| `/api/pipelines` | List runs, run details and logs; `POST /api/pipelines/{id}/run` to trigger |
| `/api/data-quality` | Quality summary, quarantined issues, issue triage (`PATCH`) |
| `/api/explorer` | Paginated, filterable record browsing for every Gold domain |
| `/api/warehouse` | Live warehouse schema |

You can also query the `gold.*` marts directly from any SQL or BI tool on `localhost:5433`.

## Warehouse Model

| Layer | Schema | Contents |
|---|---|---|
| Bronze | `bronze` | Raw payloads as JSONB plus raw text, linked to `meta.ingestion_batches`; never updated |
| Silver | `silver` | Typed, validated rows with a record hash for change detection |
| Quarantine | `quarantine` | `validation_issues`: rejected rows with rule, reason and triage status |
| Gold | `gold` | Dimensions, facts and reporting marts built by dbt |
| Meta | `meta` | Batches, pipeline runs, stage timings, quality metrics, source watermarks |

Key Gold models:

- **SEC:** `fact_sec_filing_observations` (every filing, including restatements), `fact_sec_canonical_period_facts` (latest value per period), `sec_company_financial_summary`
- **FDIC:** `fact_fdic_bank_financials` (one row per bank per quarter), `fdic_quarterly_industry_summary`
- **CFPB:** `fact_cfpb_complaints`, `cfpb_complaint_trends`
- **Synthetic:** `dim_customer` (SCD Type 2), `dim_account`, `dim_date`, `fact_transactions`, `fact_loans`, `fact_account_snapshots`, plus five reporting marts

Column-level definitions are in [`docs/data_dictionary.md`](docs/data_dictionary.md), and every validation rule is listed in [`docs/data_quality_rules.md`](docs/data_quality_rules.md).

## Testing

```bash
# Python unit + integration tests (needs PostgreSQL running)
pytest -v

# Skip tests that call the live public APIs (offline runs)
FINVAULT_SKIP_LIVE_PUBLIC_APIS=1 pytest -v          # PowerShell: $env:FINVAULT_SKIP_LIVE_PUBLIC_APIS="1"; pytest -v

# Frontend tests and production build
cd frontend
npm test -- --run
npm run build
```

The suite has 61 Python tests (33 unit, 28 integration against real PostgreSQL and dbt) and 6 Vitest tests. GitHub Actions runs both on every push (`.github/workflows/ci.yml`).

## Benchmarks

Measured with `scripts/benchmark.py` on the synthetic `benchmark` profile (seed 42), on a single Windows 11 laptop with PostgreSQL 16.6 in Docker:

| Metric | Result |
|---|---|
| Rows processed in the initial full pipeline | 915,739 (601,800 transactions) |
| Injected data-quality issues caught | 21,441 |
| End-to-end pipeline time | 143.8 s |
| Bronze load throughput | 31,531 rows/s |
| dbt Gold build + tests | 28.9 s + 11.4 s |

The method is described in [`docs/benchmark_methodology.md`](docs/benchmark_methodology.md). These are single-machine numbers, not a production load test.

## Project Structure

```text
FinVault/
├── ingestion/          # HTTP client, API clients, adapters, validators, Bronze/Silver loaders
├── warehouse/
│   ├── sql/init/       # Schema DDL, run automatically by the PostgreSQL container
│   └── dbt_project/    # Staging, intermediate and Gold models, seeds, tests
├── orchestration/      # Airflow DAGs and shared pipeline tasks
├── backend/            # FastAPI app: routes, repositories, schemas, services
├── frontend/           # React + TypeScript + Vite console
├── scripts/            # Data generator, ingestion runners, benchmark
├── tests/              # pytest unit and integration suites
├── docs/               # Architecture, data dictionary, quality rules, diagrams
└── docker-compose.yml
```

## Limitations

- Built as a single-operator console: there is no authentication or role-based access yet.
- Airflow runs with the `SequentialExecutor`, which suits one machine. Scaling to thousands of SEC filers would need a Celery or Kubernetes executor and managed PostgreSQL.
- FX conversion for the synthetic ledger uses static rates from `warehouse/dbt_project/seeds/fx_rates.csv` and is labelled as an estimate.
- For anything beyond local use, put HTTPS and a reverse proxy in front of the API and UI.

## Documentation

- [Architecture](docs/architecture.md)
- [Data dictionary](docs/data_dictionary.md)
- [Data quality rules](docs/data_quality_rules.md)
- [Benchmark methodology](docs/benchmark_methodology.md)
