-- =============================================================================
-- Databases, schemas, warehouses (bootstrap DDL)
-- Authoritative object hierarchy. Executed once by CI (schemachange); Terraform's
-- snowflake_core module manages grants/tasks/streams lifecycle on top of these objects.
-- =============================================================================

USE ROLE SYSADMIN;

-- -----------------------------------------------------------------------------
-- Database + schemas. WHY 3-day Time Travel on RAW/CURATED: a bad CDC merge can be
-- UNDROPped/rewound without a full S3 replay; the cost is extra storage, scoped only
-- to the mutable layers (ANALYTICS/OPS are cheap to rebuild, so they keep the default).
-- -----------------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS MOCHI_PROD
  DATA_RETENTION_TIME_IN_DAYS = 3
  COMMENT = 'Mochi production warehouse';

CREATE SCHEMA IF NOT EXISTS MOCHI_PROD.RAW
  DATA_RETENTION_TIME_IN_DAYS = 3
  COMMENT = 'Immutable 1:1 landing (Snowpipe targets; replay from S3 on error)';

CREATE SCHEMA IF NOT EXISTS MOCHI_PROD.CURATED
  DATA_RETENTION_TIME_IN_DAYS = 3
  COMMENT = 'Stateful CDC (Streams+Tasks) + SCD2 (dbt snapshots)';

CREATE SCHEMA IF NOT EXISTS MOCHI_PROD.ANALYTICS
  COMMENT = 'stg_ -> int_ -> fct_/dim_/mart_ + Dynamic Tables';

CREATE SCHEMA IF NOT EXISTS MOCHI_PROD.OPS
  COMMENT = 'cost_daily, alert_queue, pii_columns, dbt_artifacts_manifest';

-- -----------------------------------------------------------------------------
-- Warehouses. WHY auto_suspend=60: Snowflake bills per-second with a 60s minimum and
-- our compute is bursty; 60s suspend stops idle clusters after a minute so we pay only
-- for the duty cycle we actually use (see Batch 1 snowflake_core). auto_resume=true
-- transparently wakes them (~1-2s cold start, irrelevant for batch).
-- -----------------------------------------------------------------------------
CREATE WAREHOUSE IF NOT EXISTS TRANSFORM_XS WITH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND   = 60
  AUTO_RESUME    = TRUE
  INITIALLY_SUSPENDED = TRUE
  STATEMENT_TIMEOUT_IN_SECONDS = 3600
  COMMENT = 'dbt incremental + Snowflake task micro-batches';

CREATE WAREHOUSE IF NOT EXISTS TRANSFORM_M WITH
  WAREHOUSE_SIZE = 'MEDIUM'
  AUTO_SUSPEND   = 60
  AUTO_RESUME    = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'larger dbt models + SCD2 snapshots';

CREATE WAREHOUSE IF NOT EXISTS BATCH_M WITH
  WAREHOUSE_SIZE = 'MEDIUM'
  AUTO_SUSPEND   = 60
  AUTO_RESUME    = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'daily 01:00 reconciliation (mochi_batch_daily)';

CREATE WAREHOUSE IF NOT EXISTS ADHOC_S WITH
  WAREHOUSE_SIZE = 'SMALL'
  AUTO_SUSPEND   = 60
  AUTO_RESUME    = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'analyst ad-hoc queries';

CREATE WAREHOUSE IF NOT EXISTS OPS_XS WITH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND   = 60
  AUTO_RESUME    = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'alert_queue + cost_daily monitoring tasks';

-- -----------------------------------------------------------------------------
-- Large-table retention extension. WHY 7 days: lets us UNDROP/rewind a bad merge on the
-- biggest tables beyond the 3-day default, without enabling it everywhere (retention =
-- storage cost). Set at table level, only where it pays off.
-- -----------------------------------------------------------------------------
ALTER TABLE IF EXISTS MOCHI_PROD.RAW.SALES_ORDER_ITEMS SET MAX_DATA_EXTENSION_TIME_IN_DAYS = 7;
ALTER TABLE IF EXISTS MOCHI_PROD.RAW.EVENTS          SET MAX_DATA_EXTENSION_TIME_IN_DAYS = 7;
ALTER TABLE IF EXISTS MOCHI_PROD.RAW.EVENTS_ALERT    SET MAX_DATA_EXTENSION_TIME_IN_DAYS = 7;
