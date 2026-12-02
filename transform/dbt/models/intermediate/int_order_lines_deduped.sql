-- =============================================================================
-- int_order_lines_deduped — window dedup + surrogate key.
-- DMS CDC emits several versions of the same key (U after U, D after I); keep only the
-- latest per natural key and drop hard deletes. Generates a deterministic surrogate key
-- used as the fct_ incremental unique_key.
-- =============================================================================

with order_items as (
    select * from {{ ref('stg_sales__order_items') }}
),

orders as (
    select * from {{ ref('stg_sales__orders') }}
),

-- Latest version per line item (highest _seq / newest _ingest_ts wins).
deduped_items as (
    select *
    from order_items
    qualify row_number() over (
        partition by order_item_id
        order by _seq desc, _ingest_ts desc
    ) = 1
),

-- Latest version per order header (same window-dedup pattern).
deduped_orders as (
    select *
    from orders
    qualify row_number() over (
        partition by order_id
        order by _seq desc, _ingest_ts desc
    ) = 1
)

select
    -- Deterministic surrogate key: stable across runs, safe to use as a merge unique_key.
    sha1_hex(di.order_item_id::string)       as order_line_key,
    di.order_item_id,
    di.order_id,
    di.product_id,
    do.store_id,
    do.channel,
    do.order_ts,
    di.quantity,
    di.unit_price,
    do.discount_amount,
    do.net_amount,
    do.currency,
    di._loaded_at,
    di._ingest_ts,
    di._seq
from deduped_items di
left join deduped_orders do
    on do.order_id = di.order_id
where di.op <> 'D'   -- drop hard deletes (soft deletes handled in CURATED; analytics reads RAW)
  and do.op <> 'D'
