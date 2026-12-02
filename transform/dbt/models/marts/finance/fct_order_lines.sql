-- =============================================================================
-- fct_order_lines — order-line fact (one row per order_item_id, latest CDC version).
-- Incremental merge on the surrogate key, with a 3-day lookback on _loaded_at.
-- WHY cluster_by order_date: the dominant query predicate is "give me a day's lines";
-- clustering on order_date prunes micro-partitions and keeps scans cheap.
-- =============================================================================

{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='order_line_key',
        cluster_by=['order_date'],
        tags=['daily', 'finance']
    )
}}

with order_lines as (
    select * from {{ ref('int_order_lines_deduped') }}
    {% if is_incremental() %}
    -- WHY 3-day lookback: offline POS terminals backdate records when they reconnect, so
    -- a change to an "old" order can arrive days after the original. Re-reading the last
    -- 3 days of _loaded_at re-processes that overlap idempotently (merge on unique_key)
    -- instead of silently missing backdated rows.
    where _loaded_at >= (select dateadd(day, -3, max(_loaded_at)) from {{ this }})
    {% endif %}
),

final as (
    select
        order_line_key,
        order_item_id,
        order_id,
        product_id,
        store_id,
        channel,
        date(order_ts)                      as order_date,
        quantity,
        unit_price,
        round(quantity * unit_price, 2)     as line_gross_amount,
        discount_amount,
        net_amount,
        currency,
        _loaded_at,
        _ingest_ts,
        _seq
    from order_lines
)

select * from final
