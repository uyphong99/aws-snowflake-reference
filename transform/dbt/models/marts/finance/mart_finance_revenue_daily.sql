-- =============================================================================
-- mart_finance_revenue_daily — finance daily revenue mart.
-- GRAIN: one row per (order_date, channel). Built by mochi_batch_daily (01:00) and
-- must be ready before 07:00 ICT for Finance.
-- =============================================================================

{{
    config(
        materialized='table',
        cluster_by=['order_date'],
        tags=['daily', 'finance']
    )
}}

with lines as (
    select * from {{ ref('fct_order_lines') }}
),

-- Line-grain metrics: safe to sum directly (each line contributes once).
line_metrics as (
    select
        order_date,
        channel,
        count(distinct order_id) as orders,
        sum(quantity)            as units,
        sum(line_gross_amount)   as gross_revenue
    from lines
    group by 1, 2
),

-- Order-grain metrics: net_amount/discount_amount are order-level, so summing them per
-- line would double-count. Collapse to one row per order first, then aggregate.
order_metrics as (
    select
        order_date,
        channel,
        sum(discount_amount) as discounts,
        sum(net_amount)      as net_revenue
    from (
        select
            order_date,
            channel,
            order_id,
            any_value(discount_amount) as discount_amount,
            any_value(net_amount)      as net_amount
        from lines
        group by 1, 2, 3
    )
    group by 1, 2
)

select
    lm.order_date,
    lm.channel,
    lm.orders,
    lm.units,
    lm.gross_revenue,
    om.discounts,
    om.net_revenue
from line_metrics lm
left join order_metrics om
    on om.order_date = lm.order_date
   and om.channel   = lm.channel
