SELECT 
    order_id,
    customer_id,
    product_sku,
    quantity,
    amount_usd,
    order_date,
    _ingested_at
FROM COLLECTION.RAW.orders
ORDER BY amount_usd DESC