-- 01_audit_raw.sql: Cek counts & kualitas data mentah
SELECT 'raw_sales' AS table_name, COUNT(*) AS row_count FROM raw_sales
UNION ALL
SELECT 'raw_products', COUNT(*) FROM raw_products
UNION ALL
SELECT 'raw_factories', COUNT(*) FROM raw_factories
UNION ALL
SELECT 'raw_targets', COUNT(*) FROM raw_targets
UNION ALL
SELECT 'raw_uszips', COUNT(*) FROM raw_uszips;

-- Cek missing values, duplikat, zip leading zero
SELECT
  COUNT(*) FILTER (WHERE customer_id IS NULL) AS null_customer_id,
  COUNT(*) FILTER (WHERE units <= 0) AS invalid_units,
  COUNT(*) FILTER (WHERE sales < 0) AS negative_sales,
  COUNT(*) FILTER (WHERE postal_code LIKE '0%') AS zip_leading_zero
FROM raw_sales;