-- Mart (gold): doanh thu theo tháng × category, chỉ đơn completed.
-- Cùng định nghĩa với job Spark etl_ecommerce.py (Tháng 2) -> đối chiếu được số liệu.
with items as (select * from {{ ref('stg_order_items') }}),
     orders as (select * from {{ ref('stg_orders') }}),
     products as (select * from {{ ref('stg_products') }})

select
    to_char(o.order_date, 'YYYY-MM')      as order_month,
    p.category,
    round(sum(i.revenue))                 as revenue,
    count(distinct o.order_id)            as orders
from items i
join orders   o on i.order_id   = o.order_id
join products p on i.product_id = p.product_id
where o.order_status = 'completed'
group by 1, 2
order by 1, 2
