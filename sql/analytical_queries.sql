-- Example analytical queries executed against the WarehouseFlow marts schema.
SELECT * FROM marts.mart_monthly_revenue ORDER BY revenue_month;

SELECT * FROM marts.mart_average_order_value;

SELECT * FROM marts.mart_repeat_purchase_rate;

SELECT product_id, product_name, units_sold, item_revenue_cents
FROM marts.mart_product_performance
ORDER BY item_revenue_cents DESC
LIMIT 10;

SELECT region_id, region_name, orders, gross_revenue_cents, refund_cents, net_revenue_cents
FROM marts.mart_regional_sales
ORDER BY region_id;

SELECT * FROM marts.mart_customer_cohorts ORDER BY cohort_month;

SELECT * FROM marts.mart_customer_retention ORDER BY cohort_month, month_offset;
