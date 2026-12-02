-- =============================================================================
-- Dynamic Table: MART_OPS_STORE_HOURLY (declarative hourly operational mart)
-- =============================================================================

USE ROLE SYSADMIN;
USE DATABASE MOCHI_PROD;
USE SCHEMA ANALYTICS;

CREATE OR REPLACE DYNAMIC TABLE ANALYTICS.MART_OPS_STORE_HOURLY
  TARGET_LAG = '10 minutes'
  WAREHOUSE   = TRANSFORM_XS
  REFRESH_MODE = FULL
  INITIALIZE   = ON_CREATE
  COMMENT      = 'Store-hourly revenue/orders/units for ops dashboards'
AS
  SELECT
    o.store_id,
    date_trunc('hour', o.order_ts)          AS order_hour,
    COUNT(DISTINCT o.order_id)              AS orders,
    SUM(oi.quantity)                        AS units,
    SUM(oi.quantity * oi.unit_price)        AS gross_sales,
    SUM(o.discount_amount)                  AS discounts,
    SUM(o.net_amount)                       AS net_revenue
  FROM CURATED.ORDERS o
  JOIN CURATED.ORDER_ITEMS oi ON oi.order_id = o.order_id
  WHERE NOT o.is_deleted
    AND NOT oi.is_deleted
    -- WHY the -36h window: bounds the FULL recompute so each refresh only rescans the
    -- recent window instead of all history — keeps refresh cost flat as history grows.
    AND o.order_ts >= dateadd(hour, -36, current_timestamp())
  GROUP BY 1, 2;

-- WHY TARGET_LAG='10 minutes': an hourly aggregate doesn't need sub-minute freshness,
-- and every refresh is compute cost; 10m caps refresh frequency while staying well inside
-- the ops SLA. WHY REFRESH_MODE=FULL: tiny hour-window aggregate, so a full recompute is
-- cheap and predictable (avoids incremental query-shape constraints). WHY TRANSFORM_XS:
-- XS is sufficient for the aggregate and its short duty cycle.
