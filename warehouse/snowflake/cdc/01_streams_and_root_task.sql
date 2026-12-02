-- =============================================================================
-- CDC streams + task DAG (root + children).
--   * append-only streams on RAW (insert-only) feed the MERGE (driven by the DMS
--     "op" column I/U/D).
--   * a STANDARD stream on CURATED.ORDERS propagates merged changes downstream,
--     exposing METADATA$ACTION / METADATA$ISUPDATE for the child task.
-- =============================================================================

USE ROLE SYSADMIN;
USE DATABASE MOCHI_PROD;

-- -----------------------------------------------------------------------------
-- 1) Append-only streams on RAW landing tables. WHY APPEND_ONLY: RAW is insert-only,
--    so we capture just the INSERTs cheaply (no full change-tracking overhead). The
--    op column inside each row drives insert/update/delete.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE STREAM RAW.ORDERS_CDC_STREAM              ON TABLE RAW.SALES_ORDERS              APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.ORDERS';
CREATE OR REPLACE STREAM RAW.ORDER_ITEMS_CDC_STREAM         ON TABLE RAW.SALES_ORDER_ITEMS         APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.ORDER_ITEMS';
CREATE OR REPLACE STREAM RAW.PAYMENTS_CDC_STREAM            ON TABLE RAW.SALES_PAYMENTS            APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.PAYMENTS';
CREATE OR REPLACE STREAM RAW.REFUNDS_CDC_STREAM             ON TABLE RAW.SALES_REFUNDS             APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.REFUNDS';
CREATE OR REPLACE STREAM RAW.ORDER_DISCOUNTS_CDC_STREAM     ON TABLE RAW.SALES_ORDER_DISCOUNTS     APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.ORDER_DISCOUNTS';
CREATE OR REPLACE STREAM RAW.INVENTORY_LEVELS_CDC_STREAM    ON TABLE RAW.SALES_INVENTORY_LEVELS    APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.INVENTORY_LEVELS';
CREATE OR REPLACE STREAM RAW.STOCK_MOVEMENTS_CDC_STREAM     ON TABLE RAW.SALES_STOCK_MOVEMENTS     APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.STOCK_MOVEMENTS';
CREATE OR REPLACE STREAM RAW.CUSTOMERS_CDC_STREAM           ON TABLE RAW.CRM_CUSTOMERS             APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.CUSTOMERS';
CREATE OR REPLACE STREAM RAW.LOYALTY_MEMBERS_CDC_STREAM     ON TABLE RAW.CRM_LOYALTY_MEMBERS       APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.LOYALTY_MEMBERS';
CREATE OR REPLACE STREAM RAW.LOYALTY_REDEMPTIONS_CDC_STREAM ON TABLE RAW.CRM_LOYALTY_REDEMPTIONS   APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.LOYALTY_REDEMPTIONS';
CREATE OR REPLACE STREAM RAW.PROMOTIONS_CDC_STREAM          ON TABLE RAW.CRM_PROMOTIONS            APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.PROMOTIONS';
CREATE OR REPLACE STREAM RAW.PRODUCT_PRICES_CDC_STREAM      ON TABLE RAW.CATALOG_PRODUCT_PRICES    APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.PRODUCT_PRICES';
CREATE OR REPLACE STREAM RAW.MENU_ITEMS_CDC_STREAM          ON TABLE RAW.CATALOG_MENU_ITEMS        APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.MENU_ITEMS';
CREATE OR REPLACE STREAM RAW.STORE_HOURS_CDC_STREAM         ON TABLE RAW.CATALOG_STORE_HOURS       APPEND_ONLY = TRUE COMMENT = 'CDC feed -> CURATED.STORE_HOURS';

-- -----------------------------------------------------------------------------
-- 2) STANDARD stream on CURATED.ORDERS. Unlike the append-only streams above, this one
--    tracks INSERT/UPDATE/DELETE and exposes METADATA$ISUPDATE / METADATA$ACTION, so the
--    child task can tell a new order from an updated one and mirror soft deletes.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE STREAM CURATED.ORDERS_CHANGES
  ON TABLE CURATED.ORDERS
  COMMENT = 'Merged change feed (incl. soft deletes) for downstream child tasks';

-- -----------------------------------------------------------------------------
-- 3) Task DAG: root -> child. WHY ALLOW_OVERLAPPING_EXECUTION=FALSE: a MERGE is not
--    safe under concurrency (double-apply the same stream batch -> double-count).
--    WHY SUSPEND_TASK_AFTER_NUM_FAILURES=3: poison rows fail fast instead of retrying
--    forever. WHY SYSTEM$STREAM_HAS_DATA: gates execution so empty streams cost $0.
-- -----------------------------------------------------------------------------
-- Root task: calls the SP that batches orders + order_items (see 02_sp_merge_orders_cdc).
CREATE OR REPLACE TASK CURATED.MERGE_ORDERS_CDC
  WAREHOUSE = TRANSFORM_XS
  SCHEDULE = '5 MINUTE'   -- poll cadence; WHEN gates the actual work
  ALLOW_OVERLAPPING_EXECUTION = FALSE
  SUSPEND_TASK_AFTER_NUM_FAILURES = 3
  WHEN SYSTEM$STREAM_HAS_DATA('MOCHI_PROD.RAW.ORDERS_CDC_STREAM')
  COMMENT = 'Root: merge orders + order_items (batched in one SP)'
AS
  CALL CURATED.SP_MERGE_ORDERS_CDC();

-- Child task: runs AFTER the root. Consumes the STANDARD stream to propagate order
-- soft-deletes to order_items (uses METADATA$ISUPDATE / METADATA$ACTION).
CREATE OR REPLACE TASK CURATED.PROPAGATE_ORDER_CHANGES
  WAREHOUSE = TRANSFORM_XS
  AFTER CURATED.MERGE_ORDERS_CDC
  ALLOW_OVERLAPPING_EXECUTION = FALSE
  SUSPEND_TASK_AFTER_NUM_FAILURES = 3
  WHEN SYSTEM$STREAM_HAS_DATA('MOCHI_PROD.CURATED.ORDERS_CHANGES')
  COMMENT = 'Child: propagate order changes downstream via the standard stream'
AS
  CALL CURATED.SP_PROPAGATE_ORDER_CHANGES();

-- Resume the DAG. Each task has its own resume state — resuming the root alone does
-- NOT resume children, so both must be resumed explicitly.
ALTER TASK CURATED.MERGE_ORDERS_CDC RESUME;
ALTER TASK CURATED.PROPAGATE_ORDER_CHANGES RESUME;
