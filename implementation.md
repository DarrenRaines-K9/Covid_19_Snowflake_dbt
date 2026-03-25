# COVID-19 Data Intelligence Platform — Implementation Plan
**Project 3 | Full-Stack Solo Execution | CDC + WHO/ECDC Sources**

---

## 0. Strategic Framing

You are building a production-grade public health analytics platform as a full-stack engineer. This means you own the entire system — ingestion, orchestration, modeling, testing, and delivery. The advantage of going solo full-stack is architectural coherence: no hand-off friction, no data contract ambiguity. The risk is time. Every decision below is made to maximize delivery velocity without cutting corners on quality criteria.

**Core Thesis for Source Selection:** CDC provides the domestic ground truth for case/death/vaccination data at the county and state level. WHO/ECDC provides the international comparator lens — you can show how the US trajectory compared to global or regional trends. Together they tell a complete story: granular domestic intelligence plus international context. Defend this at presentation.

---

## 1. Repository & Project Structure

```
covid-pipeline/
├── ingestion/
│   ├── cdc/
│   │   ├── cdc_client.py          # API client with rate limiting + retry
│   │   ├── cdc_loader.py          # Snowflake raw layer loader
│   │   └── cdc_schemas.py         # Pydantic models for CDC response validation
│   ├── who/
│   │   ├── who_client.py          # WHO/ECDC client (likely CSV or REST)
│   │   ├── who_loader.py
│   │   └── who_schemas.py
│   └── common/
│       ├── snowflake_connector.py # Shared Snowflake connection utility
│       ├── logger.py              # Structured logging setup
│       └── retry.py               # Exponential backoff decorator
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_cdc_cases.sql
│   │   │   ├── stg_cdc_vaccinations.sql
│   │   │   └── stg_who_global.sql
│   │   ├── intermediate/
│   │   │   ├── int_cases_unified.sql     # Cross-source join / harmonization
│   │   │   ├── int_regional_rollups.sql
│   │   │   └── int_vaccination_coverage.sql
│   │   └── marts/
│   │       ├── mart_public_health_kpis.sql
│   │       ├── mart_geographic_comparison.sql
│   │       └── mart_data_quality.sql
│   ├── tests/
│   │   ├── generic/               # Reusable custom schema tests
│   │   └── singular/              # One-off data assertions
│   ├── macros/
│   │   └── rolling_avg.sql        # 7-day rolling average macro
│   ├── sources.yml
│   └── dbt_project.yml
├── dags/
│   └── covid_pipeline_dag.py      # Main Airflow DAG
├── dashboard/
│   └── app.py                     # Streamlit app
├── docs/
│   ├── architecture.md
│   ├── data_contracts.md
│   └── runbook.md
├── .env.example
└── docker-compose.yml             # Local Airflow environment
```

---

## 2. Snowflake Schema Design

### Schema Layout
```
DATABASE: COVID_ANALYTICS
├── RAW             # Python ingestion writes here — never touched by dbt
│   ├── CDC_CASES_RAW
│   ├── CDC_VACCINATIONS_RAW
│   └── WHO_GLOBAL_RAW
├── STAGING         # dbt: 1:1 with raw sources, light cleaning + casting
│   ├── STG_CDC_CASES
│   ├── STG_CDC_VACCINATIONS
│   └── STG_WHO_GLOBAL
├── INTERMEDIATE    # dbt: joins, business logic, cross-source harmonization
│   ├── INT_CASES_UNIFIED
│   ├── INT_REGIONAL_ROLLUPS
│   └── INT_VACCINATION_COVERAGE
└── MARTS           # dbt: analytics-ready, dashboard-facing
    ├── MART_PUBLIC_HEALTH_KPIS
    ├── MART_GEOGRAPHIC_COMPARISON
    └── MART_DATA_QUALITY
```

### Key Design Decisions
- **RAW schema is append-only.** Python ingestion always inserts; never updates or deletes. Include `ingested_at` timestamp on every raw table.
- **Staging is stateless.** Each dbt run fully refreshes staging from raw. No incremental logic until you have a reason to optimize.
- **Intermediate handles the hard join.** CDC is US-centric (state/county FIPS codes). WHO is country-level. The `int_cases_unified` model is where you reconcile geography — map US state totals to the WHO "United States" record for comparisons.
- **Marts are the contract with the dashboard.** Column names in marts should not change without a dashboard update.

---

## 3. Data Source Analysis & Ingestion Plan

### 3A. CDC COVID-19 APIs
- **Base URL:** `https://data.cdc.gov/resource/` (Socrata-powered, uses `$limit`/`$offset` pagination)
- **Priority endpoints:**
  - Cases & Deaths by State/County: `/9mfq-cb36.json` or similar — check current active endpoint
  - Vaccinations by County: `/8xkx-amqh.json`
- **Auth:** Socrata App Token (register free, avoid rate limit throttling at 1000 req/hour unauthenticated)
- **Volume:** Millions of rows historically — use date-based incremental pulls (`$where=submission_date>'2020-01-01'`)
- **Known challenges:**
  - Schema has evolved over pandemic — some columns were added mid-series
  - Some states have reporting gaps or delayed submissions
  - JSON is nested in some endpoints — flatten in ingestion layer, not dbt

**Ingestion strategy:** Pull by date range in configurable batch windows. Store raw JSON-flattened records into `RAW.CDC_CASES_RAW` with `ingested_at`, `source_url`, and `batch_id` columns added by the loader (not from the API).

### 3B. WHO/ECDC International Data
- **ECDC (preferred over WHO for automation):** `https://opendata.ecdc.europa.eu/covid19/` — flat CSV downloads, well-structured
- **Key datasets:** `casedistribution` (daily new cases/deaths by country), `vaccine_tracker`
- **Auth:** None required for ECDC CSV endpoints
- **Volume:** Country-level aggregates — small, ~200 countries, daily rows from 2020 onward
- **Known challenges:**
  - Country name/code inconsistencies (ISO 3166 vs custom codes)
  - Population figures embedded in dataset — validate against Census/UN benchmarks
  - ECDC occasionally restructures URLs — build URL as a config variable, not hardcoded

**Ingestion strategy:** Download CSV, parse with polars for speed, write to `RAW.WHO_GLOBAL_RAW`. Since volume is small, full refresh on each run is acceptable and simpler than incremental.

---

## 4. Medallion Layer Specifications

### Staging Layer Rules (what dbt staging must do)
- Cast all columns to correct types (dates as DATE, numerics as INTEGER/FLOAT — never VARCHAR)
- Rename columns to snake_case consistent naming convention
- Null-coalesce known nullable fields (e.g., `COALESCE(new_cases, 0)`)
- Add `_source` column (`'cdc'` or `'who'`) on every staging model for lineage
- No joins, no aggregations — pure column-level transformations only

### Intermediate Layer Rules
- `int_cases_unified`: Normalize CDC state-level totals to match WHO country-level US records. Include both granularities with a `geographic_level` column (`'state'`, `'country'`).
- `int_regional_rollups`: Aggregate CDC county data to state, state to national. Use window functions for 7-day rolling averages here.
- `int_vaccination_coverage`: Join CDC vaccination data to case data by state + date. Calculate vaccination rate as `doses_administered / population * 100`.

### Marts Layer Rules
- All marts must be queryable without joins — denormalized for dashboard performance
- Include human-readable labels alongside codes (e.g., `state_name` alongside `state_fips`)
- `mart_data_quality`: Expose pipeline health metrics — row counts per source per date, null rates on key fields, latest `ingested_at` per source

---

## 5. Metrics Implementation Plan

### Required Metrics (from brief)

| Metric | Implemented In | Logic Notes |
|---|---|---|
| 7-day rolling average of new cases | `int_regional_rollups` | `AVG(new_cases) OVER (PARTITION BY state ORDER BY report_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)` |
| Case fatality rate by region | `mart_public_health_kpis` | `total_deaths / NULLIF(total_cases, 0)` — use NULLIF to prevent div/zero |
| Cases per 100k population | `mart_geographic_comparison` | `(new_cases / population) * 100000` — requires population join |
| Data freshness by source | `mart_data_quality` | `DATEDIFF('day', MAX(report_date), CURRENT_DATE)` per source |
| Vaccination coverage vs case rate | `mart_public_health_kpis` | Correlation by state — scatter plot data in mart, correlation computed in Streamlit |

### Custom Metrics (your 2 additions — defend these at presentation)

**Metric 1: US vs Global Case Trajectory Index**
Compares US 7-day rolling average per 100k against the global median across WHO countries for the same date. Shows whether the US was above or below the global median at any point in the pandemic. Public health value: demonstrates how domestic policy responses compared to international peers.

**Metric 2: Reporting Lag by State**
`DATEDIFF('day', report_date, submission_date)` where both columns exist in CDC data. Surfaces which states chronically reported late. Public health value: data infrastructure and reporting reliability is itself a public health risk — late data means delayed interventions.

---

## 6. dbt Testing Strategy

### Schema Tests (sources.yml + model .yml files)
Every model gets these at minimum:
- `not_null` on primary key columns
- `unique` on primary key columns
- `accepted_values` on categorical fields (`geographic_level`, `_source`)
- `relationships` where foreign keys exist between models

### Custom Singular Tests (tests/singular/)
- `test_cdc_total_cases_not_decreasing.sql` — cumulative totals should never go down
- `test_who_country_codes_valid.sql` — all country codes must be ISO 3166
- `test_vaccination_rate_between_0_and_100.sql` — catch calculation errors early
- `test_7day_avg_not_null_after_day7.sql` — rolling avg should only be null in first 6 rows of a series

### Custom Generic Tests (tests/generic/)
- `test_freshness_within_days.sql` — parameterized test: assert max `report_date` is within N days of current date. Apply to all staging models.
- `test_no_future_dates.sql` — assert `report_date <= CURRENT_DATE` on all models

---

## 7. Airflow DAG Design

### DAG Structure
```
[ingest_cdc_cases] ──┐
                      ├──> [dbt_run_staging] ──> [dbt_run_intermediate] ──> [dbt_run_marts] ──> [dbt_test] ──> [quality_report_task]
[ingest_who_global] ─┘
```

### Task Definitions

| Task ID | Operator | Purpose |
|---|---|---|
| `ingest_cdc_cases` | PythonOperator | Run CDC ingestion script, load to RAW |
| `ingest_who_global` | PythonOperator | Download ECDC CSV, load to RAW |
| `dbt_run_staging` | BashOperator | `dbt run --select staging` |
| `dbt_run_intermediate` | BashOperator | `dbt run --select intermediate` |
| `dbt_run_marts` | BashOperator | `dbt run --select marts` |
| `dbt_test` | BashOperator | `dbt test` — fails task if tests fail |
| `quality_report_task` | PythonOperator | Query `mart_data_quality`, log summary to Airflow logs |

### DAG Config
- Schedule: `@daily` — government data typically updates once per day
- `max_active_runs: 1` — prevent concurrent runs from stepping on each other
- `retries: 2` on ingestion tasks with `retry_delay: timedelta(minutes=5)`
- `on_failure_callback` on the DAG level — log to structured output at minimum; email alert if environment supports it
- Set `catchup=False` — you don't want Airflow backfilling 3 years of runs on first deploy

---

## 8. Streamlit Dashboard Plan

### Page Structure
```
app.py
├── Overview Page         — KPI cards: total cases, CFR, vaccination rate, data freshness
├── US Deep Dive          — State-level map or bar chart, 7-day rolling avg trend lines
├── Global Comparison     — US vs global trajectory, country selector
├── Custom Metrics        — US vs Global Index, Reporting Lag by State
└── Data Quality          — Pipeline health table, freshness per source, test pass rates
```

### Technical Notes
- Use `st.cache_data` on all Snowflake query functions — avoid re-querying on every widget interaction
- Parameterize all queries by date range and geography using Streamlit sidebar widgets
- For geographic viz: `st.map` for basic lat/lon or `plotly.express.choropleth` for choropleth maps (better for state-level)
- Store Snowflake credentials in `st.secrets` — never hardcode
- Keep the dashboard read-only — Streamlit should only SELECT from marts

---

## 9. Day-by-Day Execution Plan

### Day 1 — Architecture & Foundation
- [ ] Set up Snowflake warehouse, create all four schemas (`RAW`, `STAGING`, `INTERMEDIATE`, `MARTS`)
- [ ] Create Snowflake service account with least-privilege roles: read/write on RAW for ingestion, read-only on RAW + full access to STAGING/INTERMEDIATE/MARTS for dbt
- [ ] Initialize repo with directory structure above, commit `.env.example`, set up `.gitignore` for credentials
- [ ] Stand up local Airflow with docker-compose (use official Airflow image)
- [ ] Initialize dbt project (`dbt init`), configure `profiles.yml` for Snowflake
- [ ] Make first successful API call to CDC endpoint — understand pagination, inspect raw schema
- [ ] Download one ECDC CSV — inspect columns, identify country code field, check population column
- [ ] Write `ingestion/common/snowflake_connector.py` and `ingestion/common/logger.py`
- [ ] **Day 1 exit criteria:** Both data sources confirmed accessible, Snowflake schemas exist, dbt connects successfully (`dbt debug`), Airflow UI loads

### Day 2 — Core Ingestion + Raw Layer
- [ ] Build `cdc_client.py` with pagination, rate limiting, Socrata App Token auth
- [ ] Build `who_client.py` for ECDC CSV download and parse with polars
- [ ] Create `RAW.CDC_CASES_RAW` and `RAW.WHO_GLOBAL_RAW` DDL (or let loaders create via `CREATE TABLE IF NOT EXISTS`)
- [ ] Build both loaders — write to raw with `ingested_at`, `batch_id`, `source_url` metadata columns
- [ ] Run ingestion end-to-end: data should be queryable in Snowflake raw layer
- [ ] Write `sources.yml` in dbt pointing at raw tables
- [ ] Build all three staging models — focus on correct types, naming convention, nulls
- [ ] Run `dbt run --select staging` successfully
- [ ] **Day 2 exit criteria:** Raw tables populated, staging models run clean with no errors

### Day 3 — Modeling, Testing, Orchestration
- [ ] Build all intermediate models — tackle `int_cases_unified` first (hardest join)
- [ ] Build all marts models
- [ ] Run `dbt run` full — all layers green
- [ ] Write all schema tests (not_null, unique, accepted_values)
- [ ] Write all singular and generic custom tests
- [ ] Run `dbt test` — fix any failures
- [ ] Wire Airflow DAG — all tasks defined, dependencies correct
- [ ] Test DAG end-to-end: trigger manually in Airflow UI, all tasks green
- [ ] **Day 3 exit criteria:** Full `dbt run && dbt test` passes, Airflow DAG runs end-to-end successfully

### Day 4 — Dashboard, Polish, Documentation
- [ ] Build Streamlit app: Overview page first, then each additional page
- [ ] Verify all metrics render correctly against mart data
- [ ] Write `docs/architecture.md` — explain every layer decision
- [ ] Write `docs/runbook.md` — how to run ingestion, how to run dbt, how to start Airflow, how to restart on failure
- [ ] Final end-to-end test: run full Airflow DAG, confirm dashboard reflects fresh data
- [ ] Prepare presentation structure (see Section 10)
- [ ] **Day 4 exit criteria:** Dashboard live, documentation complete, full pipeline demo-able

### Day 5 — Presentation & Stretch Goal
- [ ] Dry run full live demo: Airflow trigger → dbt run → dashboard refresh
- [ ] Prepare answers for likely Q&A topics (see Section 11)
- [ ] **Stretch:** FastAPI app with `/api/v1/summary`, `/api/v1/trends`, `/api/v1/quality/status` endpoints pulling from marts

---

## 10. Presentation Structure (20–25 min)

| Section | Duration | Key Points |
|---|---|---|
| Architecture Overview | 4 min | Diagram of all layers, why CDC + WHO/ECDC, medallion rationale |
| Technical Challenges | 5 min | CDC pagination + schema drift, WHO country code normalization, DuckDB→Snowflake lessons applied |
| Business Impact | 4 min | Walk through each metric — especially your 2 custom ones and why they matter |
| Live Demo | 7 min | Trigger DAG → show Airflow task graph → open Snowflake → open dashboard |
| Reflection | 2 min | What you'd do differently at scale, what you'd add next |
| Q&A | 3 min buffer | |

**Demo script:** Have a pre-triggered DAG run ready as backup in case live trigger has latency. Show dbt test results explicitly — evaluators care about data quality evidence.

---

## 11. Likely Q&A Topics — Prepare Answers

- **"Why Snowflake over DuckDB or Postgres for this?"** — Scalability, native Airflow + dbt integrations, columnar storage for analytical queries, separation of compute and storage
- **"How would you handle CDC schema changes in production?"** — Schema-on-read in raw, staging models as the schema adapter layer, dbt tests catch breakage immediately
- **"What happens if the WHO endpoint is down?"** — Retry logic in ingestion, Airflow retry config, partial pipeline success (CDC can run even if WHO fails with correct DAG design using separate task paths)
- **"How would you scale this to 50 states' individual portals?"** — Parameterized ingestion scripts, one DAG per source group, Snowflake dynamic tables or incremental dbt models for volume
- **"What's your data lineage story?"** — `_source` column on every model, `ingested_at` on all raw tables, dbt's built-in lineage graph, `mart_data_quality` freshness tracking

---

## 12. Risk Register

| Risk | Likelihood | Mitigation |
|---|---|---|
| CDC endpoint URL changes or is deprecated | Medium | Parameterize all URLs as env vars; check CDC data catalog on Day 1 |
| ECDC restructures CSV format | Low-Medium | Pin to a known historical URL as fallback during development |
| Snowflake credit burn during development | Medium | Use X-SMALL warehouse, auto-suspend after 1 minute idle, set spending alert |
| dbt tests fail late in project | Medium | Run `dbt test` after every modeling session, not just at end |
| Airflow environment instability | Low | Test DAG with a single-task stub on Day 1 before building full pipeline |

---

## 13. Definition of Done

The pipeline is complete when all of the following are true:

- [ ] Airflow DAG runs end-to-end without manual intervention
- [ ] `dbt test` reports 0 failures
- [ ] `mart_data_quality` shows data freshness within 24 hours for both sources
- [ ] Streamlit dashboard loads all pages without errors
- [ ] All 5 required metrics plus 2 custom metrics are visible in the dashboard
- [ ] `docs/runbook.md` is complete enough that someone else could operate the pipeline
- [ ] Live demo is rehearsed and backup screenshots exist

---

*This document is the north star. Use it to generate PRDs for each component. When in doubt, refer back to the Definition of Done.*