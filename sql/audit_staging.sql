-- 02_audit_staging.sql: Cek FK orphan, arithmetic mismatch, duplikat
SELECT
  (SELECT COUNT(*) FROM fact_sales s
   LEFT JOIN dim_product p ON s.fk_product = p.product_id
   WHERE p.product_id IS NULL) AS orphan_products,
  (SELECT COUNT(*) FROM fact_sales s
   LEFT JOIN dim_location l ON s.fk_location = l.location_id
   WHERE l.location_id IS NULL) AS orphan_locations,
  (SELECT COUNT(*) FROM fact_sales
   WHERE sales - cost != gross_profit) AS arithmetic_mismatch;