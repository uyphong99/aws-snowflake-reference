-- =============================================================================
-- OPS monitoring: 15-min task on OPS_XS.
--   * task failures via INFORMATION_SCHEMA.TASK_HISTORY
--   * stale streams (stale_after deadlines) via SHOW STREAMS + RESULT_SCAN
--   * warehouse + serverless credit usage -> OPS.cost_daily
-- =============================================================================

USE ROLE SYSADMIN;
USE DATABASE MOCHI_PROD;
USE SCHEMA OPS;

-- --- Tables the monitor writes to -------------------------------------------
CREATE TABLE IF NOT EXISTS OPS.alert_queue (
  alert_id   NUMBER AUTOINCREMENT,
  alert_type STRING,          -- 'TASK_FAILED' | 'STREAM_STALE'
  entity     STRING,          -- task / stream name
  detail     STRING,
  alert_ts   TIMESTAMP_NTZ DEFAULT current_timestamp()
);

CREATE TABLE IF NOT EXISTS OPS.cost_daily (
  usage_date                  DATE,
  warehouse_name              STRING,
  credits_used_compute        NUMBER(38,6) DEFAULT 0,
  credits_used_cloud_services NUMBER(38,6) DEFAULT 0,
  serverless_credits          NUMBER(38,6) DEFAULT 0,
  _loaded_at                  TIMESTAMP_NTZ DEFAULT current_timestamp()
);

-- --- Monitor stored procedure ------------------------------------------------
-- Requires OPS to hold SELECT on SNOWFLAKE.ACCOUNT_USAGE (grant IMPORTED PRIVILEGES on
-- the shared SNOWFLAKE database) — least-privilege alternative to ACCOUNTADMIN.
CREATE OR REPLACE PROCEDURE OPS.SP_MONITOR()
  RETURNS STRING
  LANGUAGE SQL
  EXECUTE AS CALLER
AS
$$
BEGIN
  -- 1) Failed tasks in the last 15 minutes. TASK_HISTORY is a table function over
  --    INFORMATION_SCHEMA; STATE='FAILED' means a task hit SUSPEND_TASK_AFTER_NUM_FAILURES.
  INSERT INTO OPS.alert_queue (alert_type, entity, detail)
  SELECT 'TASK_FAILED', th.name, th.error_message
  FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => dateadd(minute, -15, current_timestamp())
  )) th
  WHERE th.state = 'FAILED';

  -- 2) Stale streams. SHOW STREAMS returns "stale" + "stale_after"; read it back via
  --    RESULT_SCAN and alert on anything that passed its retention window un-consumed.
  --    NOTE: RESULT_SCAN exposes SHOW columns case-sensitively ("name"/"stale" lowercase).
  SHOW STREAMS IN DATABASE MOCHI_PROD;
  INSERT INTO OPS.alert_queue (alert_type, entity, detail)
  SELECT 'STREAM_STALE', "name", 'stale since ' || "stale_after"::STRING
  FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
  WHERE "stale" = TRUE;

  -- 3) Warehouse + serverless credit usage -> OPS.cost_daily (upsert last 24h).
  MERGE INTO OPS.cost_daily t
  USING (
    SELECT
      usage_date,
      warehouse_name,
      SUM(credits_used_compute)        AS credits_used_compute,
      SUM(credits_used_cloud_services) AS credits_used_cloud_services,
      0                                AS serverless_credits
    FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
    WHERE start_time >= dateadd(day, -1, current_timestamp())
    GROUP BY 1, 2
    UNION ALL
    SELECT
      to_date(start_time) AS usage_date,
      task_name           AS warehouse_name,
      0, 0,
      SUM(credits_used)   AS serverless_credits
    FROM SNOWFLAKE.ACCOUNT_USAGE.SERVERLESS_TASK_HISTORY
    WHERE start_time >= dateadd(day, -1, current_timestamp())
    GROUP BY 1, 2
  ) s
  ON t.usage_date = s.usage_date AND t.warehouse_name = s.warehouse_name
  WHEN MATCHED THEN UPDATE SET
    t.credits_used_compute        = s.credits_used_compute,
    t.credits_used_cloud_services = s.credits_used_cloud_services,
    t.serverless_credits          = s.serverless_credits,
    t._loaded_at                  = current_timestamp()
  WHEN NOT MATCHED THEN INSERT (usage_date, warehouse_name, credits_used_compute,
                                 credits_used_cloud_services, serverless_credits)
         VALUES (s.usage_date, s.warehouse_name, s.credits_used_compute,
                 s.credits_used_cloud_services, s.serverless_credits);

  RETURN 'monitor complete';
END;
$$;

-- --- 15-min monitor task on OPS_XS -------------------------------------------
-- WHY OPS_XS: the monitor is a handful of cheap metadata queries; XS keeps its duty
-- cycle negligible. WHY 15-min: alerting latency for a broken task/stream — downstream
-- SLAs are minutes-to-hours, so 15m detection is well inside the reaction window.
-- WHY ALLOW_OVERLAPPING_EXECUTION=FALSE: the upsert is not concurrency-safe.
CREATE OR REPLACE TASK OPS.MONITOR_TASK
  WAREHOUSE = OPS_XS
  SCHEDULE = '15 MINUTE'
  ALLOW_OVERLAPPING_EXECUTION = FALSE
  SUSPEND_TASK_AFTER_NUM_FAILURES = 3
  COMMENT = 'Task/stream/credit health check -> OPS.alert_queue + OPS.cost_daily'
AS
  CALL OPS.SP_MONITOR();

ALTER TASK OPS.MONITOR_TASK RESUME;
