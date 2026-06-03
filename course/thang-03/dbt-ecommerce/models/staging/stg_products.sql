-- Staging: products
select
    product_id,
    product_name,
    category,
    subcategory,
    unit_price,
    cost
from {{ source('raw', 'products') }}
