-- =============================================================================
-- dim_products_snapshot — SCD Type 2 for products.
-- strategy='check' because offline POS can backdate records, so there is no reliable
-- updated_at to drive a 'timestamp' strategy; 'check' compares actual column values.
-- =============================================================================

{% snapshot dim_products_snapshot %}

{{
    config(
        target_schema='CURATED',
        unique_key='product_id',
        strategy='check',
        check_cols=['product_name', 'category', 'unit_price', 'is_active'],
        tags=['scd2']
    )
}}

-- QUALIFY dedups append-only RAW to the latest version per product before snapshotting,
-- so the 'check' strategy compares the true current state (highest _seq wins).
select
    product_id,
    product_name,
    category,
    unit_price,
    is_active
from {{ source('catalog', 'CATALOG_PRODUCTS') }}
qualify row_number() over (
    partition by product_id
    order by _seq desc, _ingest_ts desc
) = 1

{% endsnapshot %}
