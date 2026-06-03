-- Staging: chuẩn hóa nhẹ bảng orders (ép kiểu ngày, đổi tên rõ ràng)
select
    order_id,
    customer_id,
    cast(order_date as date)            as order_date,
    order_status,
    payment_method,
    ship_city
from {{ source('raw', 'orders') }}
