-- =============================================================================
-- stg_sales__orders — 1:1 clean rename/cast from RAW.SALES_ORDERS.
-- No joins, no dedup, no business logic here: staging is a thin, deterministic
-- typing boundary. CDC dedup happens downstream (int_ / fct_).
-- =============================================================================

with source as (
    select * from {{ source('sales', 'SALES_ORDERS') }}
),

renamed as (
    select
        order_id,
        customer_id,
        store_id,
        order_ts::timestamp_ntz            as order_ts,
        channel,
        status,
        gross_amount::number(38, 2)        as gross_amount,
        discount_amount::number(38, 2)     as discount_amount,
        net_amount::number(38, 2)          as net_amount,
        currency,
        updated_at::timestamp_ntz          as updated_at,
        op,
        _ingest_ts::timestamp_ntz          as _ingest_ts,
        _loaded_at::timestamp_ntz          as _loaded_at,
        _seq
    from source
)

select * from renamed
