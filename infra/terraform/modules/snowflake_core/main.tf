# =============================================================================
# Snowflake core: warehouses, roles/grants, CDC streams+tasks, dynamic tables.
# Single database MOCHI_PROD with schemas RAW / CURATED / ANALYTICS / OPS.
# RAW/CURATED/ANALYTICS table DDL and Snowpipe stages/pipes live in the
# snowflake_ingestion module + dbt (Batch 2/3); this module owns the *compute and
# orchestration* layer they run on.
# =============================================================================

locals {
  db = "MOCHI_PROD"
}

# -----------------------------------------------------------------------------
# Warehouses. WHY auto_suspend=60: Snowflake bills per-second with a 60s minimum,
# and our compute is bursty (20m micro-batches, ~25m daily batch, ad-hoc queries).
# 60s suspend stops idle clusters after a minute so we only pay for seconds we use;
# auto_resume=true transparently wakes them (cold start ~1-2s, irrelevant for batch).
# Cost is driven by *duty cycle* (run time / wall clock), not size — an XS warehouse
# that runs 2m per 20m micro-batch costs ~1/10 of one left idling all hour.
# -----------------------------------------------------------------------------
locals {
  warehouses = {
    TRANSFORM_XS = { size = "XSMALL", comment = "dbt incremental + Snowflake task micro-batches" }
    TRANSFORM_M  = { size = "MEDIUM",  comment = "larger dbt models + SCD2 snapshots" }
    BATCH_M      = { size = "MEDIUM",  comment = "daily 01:00 reconciliation (mochi_batch_daily)" }
    ADHOC_S      = { size = "SMALL",   comment = "analyst ad-hoc queries" }
    OPS_XS       = { size = "XSMALL",  comment = "alert_queue + cost_daily tasks" }
  }
}

resource "snowflake_warehouse" "wh" {
  for_each                     = local.warehouses
  name                         = each.key
  warehouse_size               = each.value.size
  auto_suspend                 = 60
  auto_resume                  = true
  initially_suspended          = true
  statement_timeout_in_seconds = 3600
  comment                      = each.value.comment
}

# --- Roles (functional, least-privilege) -------------------------------------
resource "snowflake_role" "loader"     { name = "LOADER" }
resource "snowflake_role" "transformer" { name = "TRANSFORMER" }
resource "snowflake_role" "analyst"     { name = "ANALYST" }
resource "snowflake_role" "ops"         { name = "OPS" }

resource "snowflake_role_grants" "sysadmin" {
  role_name = "SYSADMIN"
  roles = [
    snowflake_role.loader.name,
    snowflake_role.transformer.name,
    snowflake_role.analyst.name,
    snowflake_role.ops.name,
  ]
}

# --- Warehouse usage grants (role -> warehouse) ------------------------------
resource "snowflake_warehouse_grant" "transform_xs" {
  warehouse_name = snowflake_warehouse.wh["TRANSFORM_XS"].name
  privilege      = "USAGE"
  roles          = [snowflake_role.transformer.name]
}
resource "snowflake_warehouse_grant" "transform_m" {
  warehouse_name = snowflake_warehouse.wh["TRANSFORM_M"].name
  privilege      = "USAGE"
  roles          = [snowflake_role.transformer.name]
}
resource "snowflake_warehouse_grant" "batch_m" {
  warehouse_name = snowflake_warehouse.wh["BATCH_M"].name
  privilege      = "USAGE"
  roles          = [snowflake_role.transformer.name]
}
resource "snowflake_warehouse_grant" "adhoc_s" {
  warehouse_name = snowflake_warehouse.wh["ADHOC_S"].name
  privilege      = "USAGE"
  roles          = [snowflake_role.analyst.name]
}
resource "snowflake_warehouse_grant" "ops_xs" {
  warehouse_name = snowflake_warehouse.wh["OPS_XS"].name
  privilege      = "USAGE"
  roles          = [snowflake_role.ops.name]
}

# --- Database / schema grants -------------------------------------------------
# WHY ownership-by-role: LOADER owns RAW (Snowpipe COPY INTO), TRANSFORMER owns
# CURATED+ANALYTICS (dbt writes), OPS owns OPS. ANALYST is read-only. Table-level
# grants for ANALYST (column masking, PII) are applied via dbt `grants` config + a
# pii_columns table in OPS (Batch 3).
resource "snowflake_database_grant" "usage" {
  database_name = local.db
  privilege     = "USAGE"
  roles = [
    snowflake_role.loader.name,
    snowflake_role.transformer.name,
    snowflake_role.analyst.name,
    snowflake_role.ops.name,
  ]
}

resource "snowflake_schema_grant" "raw_loader_insert" {
  database_name = local.db
  schema_name   = "RAW"
  privilege     = "INSERT"
  roles         = [snowflake_role.loader.name]
}
resource "snowflake_schema_grant" "raw_read" {
  database_name = local.db
  schema_name   = "RAW"
  privilege     = "SELECT"
  roles         = [snowflake_role.loader.name, snowflake_role.transformer.name]
}
resource "snowflake_schema_grant" "curated_transform" {
  database_name = local.db
  schema_name   = "CURATED"
  privilege     = "ALL PRIVILEGES"
  roles         = [snowflake_role.transformer.name]
}
resource "snowflake_schema_grant" "analytics_transform" {
  database_name = local.db
  schema_name   = "ANALYTICS"
  privilege     = "ALL PRIVILEGES"
  roles         = [snowflake_role.transformer.name]
}
resource "snowflake_schema_grant" "analytics_analyst" {
  database_name = local.db
  schema_name   = "ANALYTICS"
  privilege     = "SELECT"
  roles         = [snowflake_role.analyst.name]
}
resource "snowflake_schema_grant" "ops_ops" {
  database_name = local.db
  schema_name   = "OPS"
  privilege     = "ALL PRIVILEGES"
  roles         = [snowflake_role.ops.name]
}
resource "snowflake_schema_grant" "ops_analyst" {
  database_name = local.db
  schema_name   = "OPS"
  privilege     = "SELECT"
  roles         = [snowflake_role.analyst.name]
}

# -----------------------------------------------------------------------------
# CDC: append-only streams on RAW tables, consumed by event-driven tasks.
# 14 stateful tables get Streams+Tasks; the other RAW tables are append-only
# facts/events and are consumed by dbt incremental models directly.
# -----------------------------------------------------------------------------
locals {
  cdc_tables = {
    orders              = "SALES_ORDERS"
    order_items         = "SALES_ORDER_ITEMS"
    payments            = "SALES_PAYMENTS"
    refunds             = "SALES_REFUNDS"
    order_discounts     = "SALES_ORDER_DISCOUNTS"
    inventory_levels    = "SALES_INVENTORY_LEVELS"
    stock_movements     = "SALES_STOCK_MOVEMENTS"
    customers           = "CRM_CUSTOMERS"
    loyalty_members     = "CRM_LOYALTY_MEMBERS"
    loyalty_redemptions = "CRM_LOYALTY_REDEMPTIONS"
    promotions          = "CRM_PROMOTIONS"
    product_prices      = "CATALOG_PRODUCT_PRICES"
    menu_items          = "CATALOG_MENU_ITEMS"
    store_hours         = "CATALOG_STORE_HOURS"
  }
}

resource "snowflake_stream" "raw_cdc" {
  for_each  = local.cdc_tables
  database  = local.db
  schema    = "RAW"
  name      = upper("${each.key}_cdc_stream")
  on_table  = "\"${local.db}\".\"RAW\".\"${each.value}\""
  # WHY append_only: RAW is insert-only (never updated in place), so an append-only
  # stream captures just the INSERTs cheaply, without full change-tracking overhead.
  append_only = true
  comment     = "CDC feed -> CURATED.${upper(each.key)}"
}

# WHY a post-apply `SHOW TASKS` snapshot diff in CI: Terraform cannot diff a task's
# SQL — editing sql_statement forces a DROP+CREATE (new task id), silently breaking
# `AFTER` DAG links and `when` references. A post-apply check catches unintended
# task recreations before they ship. (13 sibling MERGE_*_CDC tasks follow this same
# template with their own key/column lists.)
resource "snowflake_task" "merge_orders_cdc" {
  database  = local.db
  schema    = "CURATED"
  name      = "MERGE_ORDERS_CDC"
  warehouse = snowflake_warehouse.wh["TRANSFORM_XS"].name

  # schedule is the *poll cadence*; `when` gates the actual MERGE so we don't burn
  # warehouse credits on empty streams. SYSTEM$STREAM_HAS_DATA only returns true when
  # new rows are pending, and a failed MERGE leaves the stream un-advanced (transactional).
  schedule = "5 MINUTE"
  when     = "SYSTEM$STREAM_HAS_DATA('${local.db}.RAW.ORDERS_CDC_STREAM')"

  # WHY false: the MERGE is not safe under concurrency — overlapping runs double-apply
  # the same stream batch (double-count / deadlock). Serialize; the stream keeps idle
  # runs cheap.
  allow_overlapping_execution = false

  # WHY 3: a poison row would otherwise retry forever, silently blocking downstream and
  # burning credits. Fail fast -> surface via OPS.alert_queue/PagerDuty -> fix -> resume.
  suspend_task_after_num_failures = 3

  comment = "Merge I/U/D rows from RAW stream into CURATED.ORDERS (soft deletes)"

  sql_statement = <<-EOT
    MERGE INTO CURATED.ORDERS t
    USING (
      -- Window dedup: DMS CDC can emit several versions of the same key in one batch;
      -- keep only the latest (highest _seq / newest _ingest_ts) before merging.
      SELECT * FROM RAW.ORDERS_CDC_STREAM
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_id ORDER BY _seq DESC, _ingest_ts DESC
      ) = 1
    ) s
    ON t.order_id = s.order_id
    WHEN MATCHED AND s.op = 'D'
      THEN UPDATE SET t.is_deleted = TRUE, t._updated_at = s._ingest_ts, t._seq = s._seq
    WHEN MATCHED
      THEN UPDATE SET
        t.store_id = s.store_id, t.status = s.status,
        t.gross_amount = s.gross_amount, t.net_amount = s.net_amount,
        t.is_deleted = FALSE, t._updated_at = s._ingest_ts, t._seq = s._seq
    WHEN NOT MATCHED AND s.op <> 'D'
      THEN INSERT (order_id, store_id, status, gross_amount, net_amount,
                   is_deleted, _updated_at, _seq)
           VALUES (s.order_id, s.store_id, s.status, s.gross_amount, s.net_amount,
                   FALSE, s._ingest_ts, s._seq)
  EOT
}

# -----------------------------------------------------------------------------
# 6 declarative Dynamic Tables: simple hourly operational aggregates.
# -----------------------------------------------------------------------------
locals {
  dynamic_tables = {
    hourly_revenue_by_store = "SELECT store_id, date_trunc('hour', order_ts) AS hour_ts, SUM(net_amount) AS revenue, COUNT(*) AS orders FROM CURATED.ORDERS WHERE NOT is_deleted AND order_ts >= dateadd(hour, -36, current_timestamp()) GROUP BY 1, 2"
    hourly_channel_orders   = "SELECT channel, date_trunc('hour', order_ts) AS hour_ts, COUNT(*) AS orders FROM CURATED.ORDERS WHERE NOT is_deleted AND order_ts >= dateadd(hour, -36, current_timestamp()) GROUP BY 1, 2"
    hourly_stockout_alerts  = "SELECT store_id, product_id, date_trunc('hour', stockout_ts) AS hour_ts, COUNT(*) AS stockouts FROM CURATED.STOCK_MOVEMENTS WHERE movement_type = 'STOCKOUT' AND stockout_ts >= dateadd(hour, -36, current_timestamp()) GROUP BY 1, 2, 3"
    hourly_menu_mix         = "SELECT product_id, date_trunc('hour', order_ts) AS hour_ts, SUM(quantity) AS units FROM CURATED.ORDER_ITEMS WHERE order_ts >= dateadd(hour, -36, current_timestamp()) GROUP BY 1, 2"
    hourly_payment_methods  = "SELECT payment_method, date_trunc('hour', paid_ts) AS hour_ts, COUNT(*) AS txns, SUM(amount) AS amount FROM CURATED.PAYMENTS WHERE paid_ts >= dateadd(hour, -36, current_timestamp()) GROUP BY 1, 2"
    hourly_labor_actuals    = "SELECT store_id, date_trunc('hour', clock_in) AS hour_ts, COUNT(DISTINCT employee_id) AS headcount FROM CURATED.EMPLOYEE_SHIFTS WHERE clock_in >= dateadd(hour, -36, current_timestamp()) GROUP BY 1, 2"
  }
}

resource "snowflake_dynamic_table" "hourly" {
  for_each  = local.dynamic_tables
  database  = local.db
  schema    = "ANALYTICS"
  name      = upper("dt_${each.key}")
  warehouse = snowflake_warehouse.wh["TRANSFORM_XS"].name

  # WHY target_lag=10m: hourly aggregates don't need sub-minute freshness, and every
  # refresh is compute cost. 10m lag caps refresh frequency while staying well inside
  # the operations SLA (p95 < 5m applies to raw events, not these aggregates).
  target_lag {
    maximum_duration = "10 minutes"
  }

  # FULL (not INCREMENTAL): these are tiny hour-window aggregates; a full recompute
  # each refresh is cheap and predictable, and avoids the query-shape constraints that
  # automatic incremental maintenance requires.
  refresh_mode = "FULL"
  initialize   = "ON_CREATE"
  query        = each.value
}