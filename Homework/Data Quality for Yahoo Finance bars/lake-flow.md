# Lake Flow Diagram – Homework 1

```mermaid
flowchart TD
    YF[("Yahoo Finance\nAAPL / MSFT / NVDA")]

    subgraph BRONZE ["Bronze  01_bronze"]
        B1["fetch_pages()\nstart/end, symbols"]
        B2[("hw1_bronze\nDelta table")]
        B1 --> B2
    end

    YF -->|"HTTP download\n1d bars"| B1
    B2 -->|"batch_id\n(taskValues / notebook.exit)"| SILVER

    subgraph SILVER ["Silver  02_silver  ─ rule order →"]
        direction LR
        S0["explode JSON payload"]
        S1{"1\u2009│\u2009baseline\nmissing_record\ninvalid_session_date\ninvalid_ohlcv"}
        S2{"2\u2009│\u2009weekend_session\nSat or Sun?"}
        S3{"3\u2009│\u2009fractional_volume\nvolume % 1 != 0?"}
        S4{"4\u2009│\u2009conflicting_bar_key\nduplicate valid rows?"}
        S5["zero_volume\nwarning count"]
        SACC[("hw1_silver\nDelta table")]
        SQUAR[("hw1_quarantine\nDelta table")]

        S0 --> S1
        S1 -->|"reject"| SQUAR
        S1 -->|"pass"| S2
        S2 -->|"reject\nweekend_session"| SQUAR
        S2 -->|"pass"| S3
        S3 -->|"reject\nfractional_volume"| SQUAR
        S3 -->|"pass"| S4
        S4 -->|"reject\nconflicting_bar_key"| SQUAR
        S4 -->|"accept"| S5
        S5 -->|"print warning\nbatch zero_volume N"| S5
        S5 --> SACC
    end

    subgraph GOLD ["Gold  03_gold"]
        G1["Monthly rollup\nCREATE OR REPLACE"]
        G2["SMA 50 / 200\nrowsBetween window"]
        G3["Crossover detection\ngolden_cross / death_cross"]
        GM[("hw1_gold_monthly\nDelta table")]
        GC[("hw1_gold_crossovers\nDelta table")]

        G1 --> GM
        G2 --> G3 --> GC
    end

    SACC -->|"all accepted bars"| G1
    SACC -->|"all accepted bars"| G2

    %% ---- example trace: rejected weekend bar (from inline check) ----
    WE(["\u25b6 INLINE: AAPL 2024-01-06 Sat\nvolume=1200.5"])
    WE -->|"Saturday -> weekend_session\n(fractional_volume NOT reached)"| SQUAR

    %% ---- example trace: accepted zero-volume bar (from inline check) ----
    ZV(["\u25b6 INLINE: NVDA 2024-01-05 Fri\nvolume=0.0"])
    ZV -->|"passes all checks\nwarning logged"| SACC
    SACC -->|"1 session, 0 volume"| GM

    style SQUAR fill:#fcc,stroke:#c00
    style SACC  fill:#cfc,stroke:#060
    style GM    fill:#cce,stroke:#33c
    style GC    fill:#cce,stroke:#33c
    style B2    fill:#fec,stroke:#c80
    style WE    fill:#fcc,stroke:#c00,stroke-dasharray:4
    style ZV    fill:#cfc,stroke:#060,stroke-dasharray:4
```

## Notes

* **batch_id handoff**: Bronze produces a SHA-256 `batch_id` and exposes it via
  `dbutils.jobs.taskValues.set` (Job) or `dbutils.notebook.exit` (driver notebook).
  Silver reads the same Bronze table using that `batch_id`; no data is re-fetched.

* **Silver rule order**: baseline checks run first so that a Saturday bar with fractional
  volume receives `weekend_session` only. Conflict detection runs last, after all
  single-row checks, so only genuinely valid rows compete.

* **Zero-volume warning path**: a zero-volume bar passes all four checks and enters Silver.
  Silver prints the count before writing. The bar counts as one `observed_session` and
  contributes 0 to `total_volume` in Gold monthly.

* **Quarantine idempotency**: `INSERT INTO hw1_quarantine REPLACE WHERE batch_id = :batch`
  makes Silver idempotent: replaying the same `batch_id` replaces only that batch's rejects.

* **Gold crossover idempotency**: `CREATE OR REPLACE TABLE hw1_gold_crossovers` rebuilds
  the table from all current Silver rows on every Gold run; replay produces the same events.

* **Dashed boxes** mark data constructed inline in `04_inline_checks`, not live Yahoo bars.
