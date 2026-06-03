-- Staging: order_items + cột tính doanh thu (quantity * unit_price * (1 - discount))
select
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    discount,
    quantity * unit_price * (1 - discount) as revenue
from {{ source('raw', 'order_items') }}
