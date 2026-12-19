CREATE OR REPLACE VIEW mart_factory_routes AS
SELECT
  p.factory_name AS factory,
  f.latitude AS factory_latitude,
  f.longitude AS factory_longitude,
  l.loc_country AS country,
  l.loc_state AS state_province,
  l.loc_postal_code AS postal_code,
  l.latitude AS customer_zip_latitude,
  l.longitude AS customer_zip_longitude,
  p.division AS catalog_division,
  CASE WHEN l.latitude IS NOT NULL THEN 'matched' ELSE 'unmatched' END AS geo_status,
  COUNT(*) AS shipment_lines,
  COUNT(DISTINCT s.order_id) AS unique_orders,
  SUM(s.units) AS total_units,
  SUM(s.sales) AS total_sales,
  SUM(s.cost) AS total_cost,
  SUM(s.gross_profit) AS total_gross_profit,
  ROUND(CAST(SUM(s.gross_profit) / NULLIF(SUM(s.sales), 0) AS numeric), 4) AS gross_margin_pct,
  ROUND(
    CAST(
      6371 * ACOS(
        LEAST(1.0,
          COS(RADIANS(f.latitude)) * COS(RADIANS(l.latitude)) *
          COS(RADIANS(l.longitude) - RADIANS(f.longitude)) +
          SIN(RADIANS(f.latitude)) * SIN(RADIANS(l.latitude))
        )
      ) AS numeric
    ),
    2
  ) AS straight_line_distance_km
FROM fact_sales s
JOIN dim_product p ON s.fk_product = p.product_id
JOIN dim_location l ON s.fk_location = l.location_id
JOIN dim_factory f ON p.factory_name = f.factory_name
GROUP BY
  p.factory_name, f.latitude, f.longitude,
  l.loc_country, l.loc_state, l.loc_postal_code,
  l.latitude, l.longitude, p.division;