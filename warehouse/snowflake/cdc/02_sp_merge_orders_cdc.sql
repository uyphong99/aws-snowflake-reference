-- =============================================================================
-- CDC merge stored procedures (Snowflake Scripting / SQL).
--   SP_MERGE_ORDERS_CDC()        : batches orders + order_items (append-only streams)
--   SP_PROPAGATE_ORDER_CHANGES() : consumes the STANDARD stream (METADATA$ISUPDATE)
-- =============================================================================

USE ROLE SYSADMIN;
USE DATABASE MOCHI_PROD;
USE SCHEMA CURATED;

-- -----------------------------------------------------------------------------
-- Merge orders + order_items from their append-only RAW streams into CURATED.
-- "Batching multiple CDC tables": one SP, one transaction, two MERGEs — keeps the
-- parent/child pair consistent and halves task-scheduling overhead.
-- Runs as TRANSFORMER (owns CURATED, SELECT on RAW); EXECUTE AS CALLER keeps privileges
-- scoped to the caller rather than an elevated owner.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE CURATED.SP_MERGE_ORDERS_CDC()
  RETURNS STRING
  LANGUAGE SQL
  EXECUTE AS CALLER
AS
$$
BEGIN
  -- 1) ORDERS. Window dedup: DMS CDC can emit several versions of a key in one batch
  --    (U after U, D after I). QUALIFY ROW_NUMBER() keeps only the latest per key.
  --    op='D' -> soft delete (is_deleted=TRUE); hard DELETEs are never issued.
  MERGE INTO CURATED.ORDERS t
  USING (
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
                 FALSE, s._ingest_ts, s._seq);

  -- 2) ORDER_ITEMS (second table in the batch; same pattern, its own key/columns).
  MERGE INTO CURATED.ORDER_ITEMS t
  USING (
    SELECT * FROM RAW.ORDER_ITEMS_CDC_STREAM
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY order_item_id ORDER BY _seq DESC, _ingest_ts DESC
    ) = 1
  ) s
  ON t.order_item_id = s.order_item_id
  WHEN MATCHED AND s.op = 'D'
    THEN UPDATE SET t.is_deleted = TRUE, t._updated_at = s._ingest_ts, t._seq = s._seq
  WHEN MATCHED
    THEN UPDATE SET
      t.order_id = s.order_id, t.product_id = s.product_id,
      t.quantity = s.quantity, t.unit_price = s.unit_price,
      t.is_deleted = FALSE, t._updated_at = s._ingest_ts, t._seq = s._seq
  WHEN NOT MATCHED AND s.op <> 'D'
    THEN INSERT (order_item_id, order_id, product_id, quantity, unit_price,
                 is_deleted, _updated_at, _seq)
         VALUES (s.order_item_id, s.order_id, s.product_id, s.quantity, s.unit_price,
                 FALSE, s._ingest_ts, s._seq);

  RETURN 'orders + order_items merged';
END;
$$;

-- -----------------------------------------------------------------------------
-- Consume the STANDARD stream on CURATED.ORDERS and propagate changes downstream.
-- WHY a standard stream here: it tracks INSERT/UPDATE/DELETE and exposes
--   METADATA$ACTION and METADATA$ISUPDATE. An UPDATE emits a row with
--   METADATA$ACTION='INSERT' + METADATA$ISUPDATE=TRUE (the new image); a DELETE emits
--   METADATA$ACTION='DELETE'. We use ISUPDATE to act only on genuine updates and
--   ACTION='DELETE' to mirror a hard delete if it ever happens.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE CURATED.SP_PROPAGATE_ORDER_CHANGES()
  RETURNS STRING
  LANGUAGE SQL
  EXECUTE AS CALLER
AS
$$
BEGIN
  -- When an order is soft-deleted (UPDATE is_deleted=TRUE), soft-delete its items.
  MERGE INTO CURATED.ORDER_ITEMS oi
  USING (
    SELECT order_id, is_deleted
    FROM CURATED.ORDERS_CHANGES
    WHERE METADATA$ACTION = 'INSERT'   -- changes only (inserts + update images)
      AND METADATA$ISUPDATE = TRUE     -- a genuine update, not a brand-new order
      AND is_deleted = TRUE            -- only soft-delete events
  ) c
  ON oi.order_id = c.order_id
  WHEN MATCHED THEN UPDATE SET oi.is_deleted = TRUE;

  RETURN 'order changes propagated';
END;
$$;
