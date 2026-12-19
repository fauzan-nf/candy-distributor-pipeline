CREATE OR REPLACE VIEW mart_shipments AS
SELECT
  s.row_id,
  s.order_id,
  s.order_date,
  s.ship_date,
  s.ship_mode,
  s.customer_id,
  s.city,
  s.state AS state_province,
  s.postal_code,
  s.region,
  s.product_id,
  p.product_name,
  p.division,
  s.units,
  s.sales AS sales_amount,
  s.cost AS cost_amount,
  s.gross_profit AS gross_profit_amount,
  ROUND(CAST(s.gross_profit / NULLIF(s.sales, 0) AS numeric), 4) AS gross_margin_pct,
  p.factory_name AS factory,
  f.latitude AS factory_latitude,
  f.longitude AS factory_longitude,
  l.loc_country AS country,
  l.loc_state,
  l.loc_postal_code,
  l.latitude AS customer_zip_latitude,
  l.longitude AS customer_zip_longitude,
  CASE
    WHEN l.latitude IS NOT NULL THEN 'matched'
    ELSE 'unmatched'
  END AS geo_status,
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
JOIN dim_factory f ON p.factory_name = f.factory_name
LEFT JOIN dim_location l ON s.fk_location = l.location_id;