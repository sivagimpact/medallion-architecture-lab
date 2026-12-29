# Capstone Write-Up: End-to-End Databricks Lakehouse Pipeline

**Author:** Sivaraman Ganesan (sivaraman.ganesan@fujitsu.com)  
**Date:** 2026-12-28  
**Pipeline:** Yahoo Finance daily stock bars — Bronze → Silver → Gold  
**Status:** Fully built and executed (all stages live in `lakehouse_dev.dbx_world_tour`)

---

## 1. Pipeline Map

The pipeline fetches daily OHLCV bars from Yahoo Finance, enforces six data-quality rules,
and publishes two Gold tables — a monthly rollup and a moving-average crossover signal table —
governed by Unity Catalog.

```
Stage 0 ── Ingestion
  Yahoo Finance REST API
  └─ yfinance 1.9.0 + fetch_yahoo.py (Python workspace module)
         │
         ▼
Stage 1 ── Bronze  (catalog: lakehouse_dev, schema: dbx_world_tour)
  hw1_bronze  — one raw snapshot row per (batch_id, source, symbol)
         │  batch_id propagated as task value
         ▼
Stage 2 ── Silver
  hw1_silver      — 3,750 accepted daily bars (MERGE on bar key)
  hw1_quarantine  — rejected rows with reject_reason code
         │  six DQ rules applied between Bronze and Silver
         ▼
Stage 3 ── Gold
  hw1_gold_monthly     — monthly OHLCV rollup (180 rows, 60 months × 3 symbols)
  hw1_gold_crossovers  — SMA-50 / SMA-200 crossover events (18 events)
         │
         ▼
Stage 4 ── Governance
  Unity Catalog — catalog lakehouse_dev, schema dbx_world_tour
  Fine-grained access: SELECT on Gold only for analysts
  Column lineage tracked automatically across all three layers
         │
         ▼
Stage 5 ── Scheduling
  Lakeflow Jobs — 3 tasks (bronze → silver → gold), depends_on wiring
  Trigger: daily cron (weekdays 06:00 ET) or file-arrival
```

---

## 2. Feature Mapping

| Stage | Databricks Feature | Why it fits |
|---|---|---|
| **Ingestion** | `yfinance` library + Python workspace file (`fetch_yahoo.py`) | A reusable Python module keeps HTTP logic decoupled from notebook code; no connector required for a public REST API, keeping the ingestion layer lightweight. |
| **Bronze** | Delta Lake table + `MERGE INTO` on `(batch_id, source, symbol)` | ACID MERGE ensures re-running Bronze with the same `batch_id` is idempotent — exactly one snapshot row per ticker survives, enabling safe replay without re-fetching Yahoo. |
| **Silver** | Delta Lake `MERGE INTO` + `CHECK` constraint (`valid_ohlcv`) | MERGE deduplicates on the natural bar key (`source, symbol, bar_interval, bar_date`); the storage-layer CHECK constraint (`high > low > 0`) makes it physically impossible to persist an invalid bar even via direct SQL. |
| **Quarantine** | Delta Lake table + `INSERT … REPLACE WHERE batch_id = :batch` | Atomic replace-on-batch guarantees that replaying Silver produces an identical quarantine for the same input, with no residual rows from earlier attempts. |
| **Gold** | Delta Lake `CREATE OR REPLACE TABLE` with window functions | A full refresh from Silver is cheap at this scale (≤ 3,750 rows) and guarantees Gold is always consistent with the current Silver state; `CREATE OR REPLACE` is therefore simpler and safer than an incremental MERGE. |
| **Governance** | Unity Catalog (`lakehouse_dev.dbx_world_tour`) | Unity Catalog provides a single namespace for schemas, table-level and column-level grants, and automatic lineage from Bronze through Gold — no manual lineage documentation needed. |
| **Scheduling** | Lakeflow Jobs (3 tasks, `depends_on`, task-value passing) | Native `{{tasks.bronze.values.batch_id}}` task-value reference propagates Bronze's output to Silver and Gold without an external state store, and `depends_on` enforces correct execution order with no extra logic. |

---

## 3. Data Quality and Governance

### Access control

All tables are created in the Unity Catalog schema **`lakehouse_dev.dbx_world_tour`**.
The recommended privilege model is:

- **Pipeline service principal** — `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE`, `MODIFY`
  on `dbx_world_tour` to write Bronze, Silver, and Gold.
- **Analyst role** — `SELECT` on `hw1_gold_monthly` and `hw1_gold_crossovers` only.
  Analysts have no direct access to `hw1_bronze` or `hw1_silver`, preventing accidental
  reads of unvalidated raw data.
- **Audit** — Unity Catalog logs every `SELECT` and `MODIFY` in the system audit log,
  giving a full access trail without additional instrumentation.

### Data quality check between Silver and Gold

The primary gate is the **`valid_ohlcv` CHECK constraint** on `hw1_silver`:

```sql
CONSTRAINT valid_ohlcv CHECK (open > 0 AND high > 0 AND low > 0 AND close > 0
                               AND high >= low AND high >= open AND high >= close)
```

This constraint is enforced at the Delta storage layer, so any row that violates it —
whether written by the pipeline or by a direct SQL INSERT — is rejected with an
`AnalysisException` before it can persist. Because Gold is rebuilt entirely from Silver,
this single constraint guarantees that every price value in the monthly rollup and
crossover table is non-negative and internally consistent (high ≥ low, high ≥ open/close).

Additional Silver rules that protect Gold data quality:

| Rule | What it catches |
|---|---|
| `dropDuplicates` | Exact row-level duplicates from repeated API calls |
| `invalid_session_date` | Bars where the parsed date does not match the raw string |
| `weekend_session` | Bars on Saturday (dayofweek = 1) or Sunday (dayofweek = 7) |
| `fractional_volume` | Bars where `volume % 1.0 ≠ 0` (non-integer share count) |
| `conflicting_bar_key` | Bars where the same (source, symbol, interval, date) key has more than one valid version |

In this run, **0 rows were quarantined** for AAPL, MSFT, and NVDA over the 2022-01-01 to
2026-12-28 date range, confirming that Yahoo Finance returned clean, complete data.

---

## 4. Scheduling

The pipeline is defined as a **Lakeflow Jobs** job with three tasks:

| Task name | Notebook | Depends on | Key parameter |
|---|---|---|---|
| `bronze` | `01_bronze` | _(start)_ | `symbols`, `start`, `end` |
| `silver` | `02_silver` | `bronze` | `batch_id = {{tasks.bronze.values.batch_id}}` |
| `gold` | `03_gold` | `silver` | `batch_id` (same value) |

**Task-value wiring:** Bronze calls `dbutils.jobs.taskValues.set(key="batch_id", value=batch_id)`
at the end of its run. Silver and Gold receive that value via the
`{{tasks.bronze.values.batch_id}}` substitution, so both stages always process the exact
batch that Bronze just wrote — no manual copy-paste of the batch ID is needed.

**Trigger options:**

- **Scheduled cron** — `0 0 10 ? * MON-FRI` (10:00 UTC, weekdays) runs the pipeline each
  trading day shortly after US markets open.
- **File arrival** — a continuous trigger watching the Bronze volume path can fire the job
  as soon as a new raw snapshot arrives, reducing latency for intraday use cases.

The `00_driver` orchestrator notebook reproduces the same three-stage sequence using
`dbutils.notebook.run`, which is useful for ad-hoc re-runs and development without
spinning up a full job cluster.

---

## 5. Next Steps

### 30-day learning goals

1. **Replace batch Bronze ingestion with Auto Loader streaming.**  
   Rewrite `01_bronze` to use `spark.readStream.format("cloudFiles")` over a monitored
   volume path, and update Silver to use `trigger(availableNow=True)` for near-real-time
   bar processing. Measure end-to-end latency from file drop to Gold refresh.

2. **Apply Unity Catalog column masking to Silver close prices.**  
   Create a masking policy that returns `NULL` for users outside the `analytics_role`
   on the `close` column of `hw1_silver`. Verify with two separate identities that the
   mask is enforced at query time, confirming Unity Catalog's column-level security model.

3. **Score ≥ 85% on two consecutive Databricks Data Engineer Associate mock exams.**  
   Complete at least one timed practice exam per week using the official Databricks exam
   guide. Focus on the Delta Lake, Unity Catalog, and Lakeflow Jobs sections, which
   map directly to the work in this challenge.

### Certification path

**[Databricks Certified Data Engineer Associate](https://www.databricks.com/learn/certification/data-engineer-associate)**

This certification covers every topic practised in this challenge: medallion architecture,
Delta Lake ACID operations, Unity Catalog data governance, and Lakeflow Jobs orchestration.
Because the pipeline built here aligns closely with the exam syllabus, the remaining gap
is primarily exam technique and a few theoretical topics (e.g., Z-order clustering, Change
Data Feed) rather than new conceptual ground. Earning the certification within 30 days
provides a concrete, verifiable outcome that links this hands-on project to a recognised
industry credential.

---

*All stages described above are fully built and have been executed against live Yahoo Finance
data. No parts of this write-up are design-only.*
