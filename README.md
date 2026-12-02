# Mochi Data Platform — Reference Monorepo

An idiomatic, production-grade architectural reference for a senior data-engineering
interview. **Mochi** is an F&B retail chain (~900 stores) with a lake + warehouse data
platform on AWS (S3, DMS, Glue, Kinesis, Firehose, MWAA) and Snowflake (Streams, Tasks,
Dynamic Tables, dbt).

> No live cloud credentials or local simulators are required. The point of this repo is
> **authentic syntax, clean structure, and the reasoning behind every parameter** — each
> critical setting carries a `# WHY:` / `-- WHY:` comment explaining the trade-off and the
> failure mode it prevents.

---

## 1. Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        RDS[("RDS Postgres<br/>34 tables / 3 schemas<br/>sales 22 · crm 8 · catalog 4")]
        POS["POS / App events<br/>~5k events/s · ~1 KB"]
        SFTP["6 partner SFTP files<br/>settlement · loyalty_points · ..."]
    end

    subgraph ING["Ingestion plane — no business logic"]
        DMS["AWS DMS<br/>3 full-load-and-cdc tasks → CSV"]
        KDS["Kinesis Data Streams<br/>24 shards"]
        EFO["EFO + Lambda<br/>~70ms alerting"]
        FH["Firehose<br/>enrich → dynamic-partition → Parquet"]
        GLUE["Glue PySpark 4.0<br/>job bookmarks + type cast"]
        S3[("S3 raw landing<br/>batch · batch_parquet · events")]
        SQS["SQS → Snowpipe<br/>AUTO_INGEST"]
    end

    subgraph SF["Snowflake · MOCHI_PROD"]
        RAW[("RAW<br/>immutable 1:1 landing")]
        CUR[("CURATED<br/>CDC streams+tasks · SCD2")]
        ANA[("ANALYTICS<br/>stg→int→fct/dim/mart · DTs")]
        OPS[("OPS<br/>cost_daily · alert_queue · ...")]
    end

    subgraph ORCH["Orchestration"]
        MWAA["MWAA Airflow 2.7<br/>mochi_cdc_microbatch · mochi_batch_daily"]
        TSK["Snowflake Tasks<br/>event-driven (streams)"]
        DBT["dbt Core 1.8+<br/>140+ models · 380+ tests"]
    end

    RDS --> DMS --> S3 --> GLUE --> S3 --> SQS --> RAW
    POS --> KDS --> EFO --> ALERTS["POS / stockout alerts ~70ms"]
    KDS --> FH --> S3
    SFTP --> S3
    RAW --> CUR --> ANA
    MWAA --> GLUE
    MWAA --> DBT --> ANA
    TSK --> CUR
```

**Two lanes, one stream.** POS/App events land in one Kinesis stream (24 shards) and fork:

- **Branch A — real-time alert lane:** Enhanced Fan-Out (EFO) → Lambda → ~70ms POS/stockout
  alerts. Bypasses Snowflake entirely (latency, not analytics, is the goal).
- **Branch B — warehouse archive lane:** Firehose → Lambda enrich → dynamic partitioning →
  native Parquet → S3 → Snowpipe → `RAW.EVENTS`.

**Batch lane.** RDS Postgres → DMS (CSV, `full-load-and-cdc`) → S3 → Glue (bookmarks, cast
only) → Parquet → Snowpipe → `RAW`.

### Why 42 physical `RAW` tables from 50 logical sources

`34 RDS tables + 2 event tables (EVENTS, EVENTS_ALERT) + 6 SFTP files = 42 RAW tables`.
The 50 logical sources are 34 RDS tables + 10 event streams (5 topics × 2 lanes) + 6 SFTP
files; the 10 event streams collapse into 2 physical tables because both lanes of a topic
share a schema.

---

## 2. SLAs

| Pipeline | SLA | Cadence / budget | Mechanism |
|---|---|---|---|
| Finance daily revenue mart | ready **before 07:00 ICT** | batch `01:00 → 01:25` (~25m median) | MWAA `mochi_batch_daily` → `dbt build --select tag:daily` |
| Ops event freshness (warehouse lane) | **p50 2m20s / p95 < 5m** | continuous | Firehose 128MB / 120s buffer → Snowpipe |
| Real-time POS/stockout alerting | **~70ms** | continuous | Kinesis EFO + Lambda (bypasses Snowflake) |
| CDC micro-batch | every **20m** | `mochi_cdc_microbatch` | S3-prefix check → Glue → Snowpipe → Streams+Tasks |

---

## 3. Plane separation & hard rules

| Plane | Owns | Must NOT |
|---|---|---|
| **Ingestion** (AWS) | transport + type casting + partitioning | business logic, record-level dedup, joins |
| **RAW** | immutable 1:1 landing (`_loaded_at`, `_ingest_ts`, `_seq`) | updates in place (replay from S3 on error) |
| **CURATED** | stateful CDC (Streams+Tasks) + SCD2 (dbt snapshots) | any downstream joins meant for ANALYTICS |
| **ANALYTICS** | `stg_` → `int_` → `fct_`/`dim_`/`mart_` + Dynamic Tables | reading RAW directly |
| **OPS** | observability & control (`cost_daily`, `alert_queue`, `pii_columns`, `dbt_artifacts_manifest`) | business aggregates |

**Single source of time.** MWAA owns *batch schedules*; Snowflake Tasks are strictly
*event-driven* (`WHEN SYSTEM$STREAM_HAS_DATA(...)`). The two never overlap on cron — a
Snowflake task only polls, and only runs when its stream has pending rows. This avoids the
classic "two schedulers race the same table" bug.

---

## 4. Naming conventions

| Scope | Convention | Example |
|---|---|---|
| Snowflake DB | one DB per environment | `MOCHI_PROD` |
| Snowflake schemas | layer names | `RAW`, `CURATED`, `ANALYTICS`, `OPS` |
| `RAW` tables | `UPPER_SNAKE`, source-schema prefix | `SALES_ORDERS`, `CRM_CUSTOMERS` |
| CDC streams | `<entity>_CDC_STREAM` (RAW schema) | `ORDERS_CDC_STREAM` |
| CDC tasks | `MERGE_<ENTITY>_CDC` (CURATED schema) | `MERGE_ORDERS_CDC` |
| dbt models | `stg_` → `int_` → `fct_`/`dim_`/`mart_` | `stg_orders`, `fct_sales`, `mart_finance_daily_revenue` |
| Dynamic Tables | `DT_*` (ANALYTICS schema) | `DT_HOURLY_REVENUE_BY_STORE` |
| Warehouses | purpose + size | `TRANSFORM_XS`, `BATCH_M`, `ADHOC_S`, `OPS_XS` |
| Roles | functional, all-caps | `LOADER`, `TRANSFORMER`, `ANALYST`, `OPS` |
| Metadata columns | `_`-prefixed | `_loaded_at`, `_ingest_ts`, `_seq`, `is_deleted` |
| S3 prefixes | `raw/<area>/dt=/hour=` | `raw/batch_parquet/sales/orders/dt=2024-01-01/hour=01/` |
| AWS resources | `mochi-<env>-<resource>` | `mochi-prod-events`, `mochi-prod-dms-csv-to-parquet` |
| Terraform | kebab-case modules, `_`-separated resources | `aws_ingestion`, `snowflake_core` |

**Metadata column contract** (present on every `RAW` table):
- `_loaded_at` — Snowpipe COPY timestamp (arrival into Snowflake).
- `_ingest_ts` — DMS/Firehose ingest timestamp (arrival into S3).
- `_seq` — monotonic per-row sequence (Snowflake `SEQUENCE` at COPY time), used to order
  multiple versions of the same key in the CURATED dedup window.
- `is_deleted` — soft-delete flag (set in CURATED, never a hard `DELETE`).

---

## 5. Repository structure

```
.
├── README.md
├── infra/terraform/
│   ├── environments/prod/main.tf          # S3 backend + DynamoDB lock + module wiring
│   └── modules/
│       ├── aws_ingestion/main.tf          # DMS, S3/lifecycle, Glue, Kinesis+EFO, Firehose
│       └── snowflake_core/main.tf         # warehouses, roles/grants, streams, tasks, DTs
├── ingestion/
│   ├── glue/jobs/dms_csv_to_parquet.py    # bookmarks + DMS I/U/D + cast -> Parquet
│   └── firehose_lambda/transform_events.py# enrich + dynamic-partition keys
├── dbt/                                   # (Batch 2) models, snapshots, tests, seeds
├── airflow/                               # (Batch 2) MWAA DAGs
└── sql/                                   # (Batch 2) RAW DDL + Snowpipe pipes/stages
```

*(Batches 2 & 3 add `dbt/`, `airflow/`, the Snowpipe module, and the RAW DDL.)*

---

## 6. Cost & failure lessons (the "why" behind the guardrails)

1. **Glue startup DPU waste** — Glue bills a 10-minute minimum per run; triggering it on an
   empty S3 prefix burns DPU for nothing. `mochi_cdc_microbatch` checks the `batch/` prefix
   for new keys *before* starting the job, so a 20m micro-batch that found nothing costs $0.
2. **`auto_suspend = 60` + duty cycle** — Snowflake bills per-second with a 60s floor, so an
   idle warehouse still costs 1 credit-hour/hour. Micro-batches run ~2m of every 20m, so 60s
   suspend turns a ~10% duty cycle into ~10% of the idle bill. `auto_resume` hides the
   ~1–2s cold start from batch (irrelevant) workloads.
3. **`ALLOW_OVERLAPPING_EXECUTION = FALSE`** — a CDC `MERGE` is not safe under concurrency:
   two overlapping runs double-apply the same stream batch (double-counts, deadlocks).
   Serializing is cheap because the stream makes idle runs a no-op.
4. **`SUSPEND_TASK_AFTER_NUM_FAILURES = 3`** — a poison row would otherwise retry forever,
   silently blocking downstream and burning credits. Failing fast surfaces the problem via
   `OPS.alert_queue`/PagerDuty instead of letting it rot.
5. **3-day lookback on `_loaded_at`** (dbt incremental) — offline POS terminals backdate
   records when they reconnect; a naive `_loaded_at > max(_loaded_at)` window misses them.
   A 3-day lookback re-processes the overlap cheaply and idempotently (surrogate `unique_key`).
6. **No dedup in Glue** — DMS CDC legitimately emits several versions of a key (U after U,
   D after I). Dedup is *stateful*, so it belongs in CURATED (`QUALIFY ROW_NUMBER()`), keeping
   Glue stateless, bookmark-idempotent, and replay-safe.
7. **`severity: error` (not `warn`)** in dbt tests — `warn` lets bad data flow silently into
   the finance mart; `error` fails the DAG so the 07:00 SLA never ships a wrong number.
8. **Post-apply `SHOW TASKS` check** — Terraform can't diff a task's SQL; editing
   `sql_statement` forces `DROP + CREATE` (a new task id), silently breaking `AFTER` DAG links
   and `when` references. A CI snapshot diff of `SHOW TASKS` catches unintended recreations.
9. **Uniform DMS op flags** (`IncludeOpForFullLoad=true`) — full load emits `Op='I'` for every
   row, so full-load and CDC produce one uniform `I`/`U`/`D` format downstream.
10. **Firehose 128MB / 120s buffer** — 128MB is the *primary* trigger for high-volume
    partitions (fewer, larger Parquet files → faster Snowpipe + better pruning); 120s bounds
    low-volume partitions so warehouse freshness stays at p95 < 5m. The ~70ms lane is EFO, not
    Firehose.
11. **3-day Time Travel / 7-day `MAX_DATA_EXTENSION_TIME_IN_DAYS`** on large tables — default
    Time Travel is 1 day; extending to 3 (and 7 for large tables, set via `ALTER TABLE`) lets
    us `UNDROP`/rewind a bad merge without a full S3 replay. It costs storage, so it's scoped
    to RAW/CURATED, not every table.
12. **EFO vs Firehose lanes** — shared Kinesis consumers throttle at 2MB/s *per consumer*;
    EFO gives the alert Lambda a dedicated 2MB/s *per shard* (~70ms). Firehose uses a standard
    consumer because its SLA is minutes, not milliseconds — don't pay for EFO where you don't
    need it.

---

## 7. Getting started

This repo is a **read-only reference** — it does not require credentials or `apply`.

- **Review the architecture:** start at this README, then read the Terraform modules (the
  `# WHY:` comments carry the design rationale).
- **Trace one row:** batch → `dms_csv_to_parquet.py`; streaming → `transform_events.py`; then
  `snowflake_core/main.tf` for the Streams/Tasks/Dynamic Tables that consume them.
- **Batches:** Batch 2 adds `dbt/` (models, snapshots, tests), `airflow/` (MWAA DAGs), and the
  Snowpipe/SQS + RAW DDL. Batch 3 adds SFTP ingestion, PII masking, and cost/observability
  models.