# evidence.md – Homework 1: Data Quality for Yahoo Finance Bars

## Run settings

| Parameter | Value |
|-----------|-------|
| Catalog   | `lakehouse_dev` |
| Schema    | `dbx_world_tour` |
| Prefix    | `hw1` |
| Symbols   | `AAPL, MSFT, NVDA` |
| start     | `2022-01-01` |
| end       | `2026-12-28` |
| inject_bad_bar | `no` |
| run_storage_lab | `no` |
| Bronze batch_id | `9c1a578bd12d9eede6ddf9915216b8d9688787ab8529bbfc780c9ed21d59e289` |

---

## 1. Bronze snapshot check

Run after Bronze completes. Expected: one snapshot row per symbol for the batch.

```sql
SELECT source, symbol, requested_from, requested_to_exclusive
FROM   <catalog>.<schema>.hw1_bronze
WHERE  batch_id = '<batch_id>'
ORDER  BY symbol;
```

```
+------+------+--------------+----------------------+
|source|symbol|requested_from|requested_to_exclusive|
+------+------+--------------+----------------------+
|yahoo |AAPL  |2022-01-01    |2026-12-28            |
|yahoo |MSFT  |2022-01-01    |2026-12-28            |
|yahoo |NVDA  |2022-01-01    |2026-12-28            |
+------+------+--------------+----------------------+
```

---

## 2. Silver accepted bar counts per ticker

```sql
SELECT symbol,
       COUNT(*)       AS accepted_bars,
       MIN(bar_date)  AS first_date,
       MAX(bar_date)  AS last_date,
       SUM(volume)    AS total_volume
FROM   <catalog>.<schema>.hw1_silver
GROUP  BY symbol
ORDER  BY symbol;
```

```
+------+-------------+----------+----------+------------+
|symbol|accepted_bars|first_date|last_date |total_volume|
+------+-------------+----------+----------+------------+
|AAPL  |1250         |2022-01-03|2026-12-24|76687406200 |
|MSFT  |1250         |2022-01-03|2026-12-24|33572996300 |
|NVDA  |1250         |2022-01-03|2026-12-24|448101536000|
+------+-------------+----------+----------+------------+
```

---

## 3. Quarantine counts by reason (batch)

```sql
SELECT reject_reason, COUNT(*) AS cnt
FROM   <catalog>.<schema>.hw1_quarantine
WHERE  batch_id = '<batch_id>'
GROUP  BY reject_reason
ORDER  BY cnt DESC;
```

No rejects — quarantine rows for this batch: **0**.

---

## 4. Zero-volume warning count

Silver prints this during classification:
```
zero_volume warning count for batch <batch_id>: <N>
```

zero_volume accepted bars in silver: **0** (all 3 750 accepted bars had non-zero volume).

---

## 5. Gold monthly – reconcile one ticker and month

Pick one ticker (e.g. AAPL) and one month (e.g. 2026-11-01).

```sql
-- From Gold
SELECT symbol, bar_month, observed_sessions, total_volume
FROM   <catalog>.<schema>.hw1_gold_monthly
WHERE  symbol = 'AAPL' AND bar_month = '2026-11-01';

-- From Silver (must match)
SELECT COUNT(*) AS observed_sessions, SUM(volume) AS total_volume
FROM   <catalog>.<schema>.hw1_silver
WHERE  symbol = 'AAPL'
  AND  bar_date >= '2026-11-01'
  AND  bar_date <  '2026-12-01';
```

**Gold:**
```
+------+----------+-----------------+------------+
|symbol|bar_month |observed_sessions|total_volume|
+------+----------+-----------------+------------+
|AAPL  |2026-11-01|20               |1.0053555E9 |
+------+----------+-----------------+------------+
```

**Silver (reconciliation):**
```
+-----------------+------------+
|observed_sessions|total_volume|
+-----------------+------------+
|20               |1005355500  |
+-----------------+------------+
```

✅ Both rows agree: 20 sessions, 1 005 355 500 total volume.

---

## 6. Crossover events

```sql
SELECT symbol, bar_date, signal_type,
       ROUND(sma_50, 4) AS sma_50, ROUND(sma_200, 4) AS sma_200
FROM   <catalog>.<schema>.hw1_gold_crossovers
ORDER  BY symbol, bar_date;
```

```
+------+----------+------------+--------+--------+
|symbol|bar_date  |signal_type |sma_50  |sma_200 |
+------+----------+------------+--------+--------+
|AAPL  |2023-03-23|golden_cross|148.3402|147.8826|
|AAPL  |2024-03-13|death_cross |183.7712|183.8703|
|AAPL  |2024-06-13|golden_cross|182.4854|182.2824|
|AAPL  |2025-04-07|death_cross |228.194 |228.8419|
|AAPL  |2025-09-15|golden_cross|221.5888|221.5518|
|MSFT  |2023-03-21|golden_cross|253.2808|252.5034|
|MSFT  |2024-11-01|death_cross |420.6874|420.8283|
|MSFT  |2024-11-13|golden_cross|421.7072|421.4811|
|MSFT  |2024-11-25|death_cross |421.6594|421.8169|
|MSFT  |2024-12-13|golden_cross|423.9934|423.7687|
|MSFT  |2025-02-25|death_cross |425.6992|426.2149|
|MSFT  |2025-06-10|golden_cross|419.9936|418.6628|
|MSFT  |2026-01-21|death_cross |482.722 |482.9756|
|MSFT  |2026-08-31|golden_cross|433.2104|431.1687|
|NVDA  |2023-01-24|golden_cross|16.2461 |16.2437 |
|NVDA  |2025-03-20|death_cross |127.3866|127.7496|
|NVDA  |2025-06-27|golden_cross|129.5612|129.2035|
|NVDA  |2026-11-27|death_cross |202.2774|202.6763|
+------+----------+------------+--------+--------+
```

Total: 18 events — AAPL 5, MSFT 9, NVDA 4.

---

## 7. Inline Spark check results

Run `04_inline_checks` and paste the final output lines:

```
PASS: Saturday + fractional volume -> reject_reason = 'weekend_session'
PASS: Friday + fractional volume -> reject_reason = 'fractional_volume'
PASS: Friday + zero volume -> accepted (reject_reason = None)
PASS: zero-volume bar -> observed_sessions = 1, total_volume = 0.0
PASS: warm_up_count before session 201 = 0
PASS: golden_cross on 2010-10-11  prev_sma50=100.0000 <= prev_sma200=100.0000  curr_sma50=101.0000 > curr_sma200=100.2500
PASS: death_cross  on 2011-03-18  prev_sma50=122.0000 >= prev_sma200=121.5000  curr_sma50=120.0000 < curr_sma200=121.2500
Total events: 2  (golden_cross: 1, death_cross: 1)
All crossover inline checks passed.
```

---

## 8. Replay comparison

Rerun Silver with the **same** `batch_id` (do not re-fetch Yahoo Finance data).
Then rerun Gold.

### Silver replay check

```sql
-- Row count must be identical to the first run
SELECT COUNT(*) AS total_silver_rows FROM <catalog>.<schema>.hw1_silver;

-- Quarantine for this batch must be identical
SELECT reject_reason, COUNT(*) AS cnt
FROM   <catalog>.<schema>.hw1_quarantine
WHERE  batch_id = '<batch_id>'
GROUP  BY reject_reason;

-- No duplicate bar keys after replay
SELECT source, symbol, bar_interval, bar_date, COUNT(*) AS n
FROM   <catalog>.<schema>.hw1_silver
GROUP  BY source, symbol, bar_interval, bar_date
HAVING COUNT(*) > 1;
```

```
total_silver_rows : 3750   (identical to first run)
quarantine rows   : 0      (no rejects, same as first run)
duplicate bar keys: 0      (MERGE guarantees idempotency)
```

### Gold replay check

```sql
-- Monthly Gold must be identical
SELECT symbol, COUNT(*) AS month_rows, SUM(observed_sessions) AS total_sessions
FROM   <catalog>.<schema>.hw1_gold_monthly
GROUP  BY symbol
ORDER  BY symbol;

-- Crossover rows must be identical
SELECT symbol, COUNT(*) AS events
FROM   <catalog>.<schema>.hw1_gold_crossovers
GROUP  BY symbol;
```

**Gold monthly (before = after replay — CREATE OR REPLACE is deterministic):**
```
+------+----------+--------------+
|symbol|month_rows|total_sessions|
+------+----------+--------------+
|AAPL  |60        |1250          |
|MSFT  |60        |1250          |
|NVDA  |60        |1250          |
+------+----------+--------------+
```

**Gold crossovers (before = after replay):**
```
+------+------+
|symbol|events|
+------+------+
|AAPL  |5     |
|MSFT  |9     |
|NVDA  |4     |
+------+------+
```

✅ All replay checks pass — Silver MERGE and Gold CREATE OR REPLACE are both idempotent.
