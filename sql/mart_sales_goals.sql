CREATE OR REPLACE VIEW mart_sales_goals AS
SELECT
  t."Division" AS division,
  t."Target" AS target_amount,
  COALESCE(SUM(s.sales), 0) AS actual_amount,
  COALESCE(SUM(s.sales), 0) - t."Target" AS gap,
  ROUND(CAST(COALESCE(SUM(s.sales), 0) / NULLIF(t."Target", 0) AS numeric), 4) AS achievement_rate
FROM raw_targets t
LEFT JOIN dim_product p ON p.division = t."Division"
LEFT JOIN fact_sales s ON s.fk_product = p.product_id
GROUP BY t."Division", t."Target";