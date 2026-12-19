# Arsitektur Pipeline US Candy Distributor

## Alur Data (Medallion)

CSV (data/source)
  -> Bronze: MinIO candy-bronze/raw (CSV mentah, extract.py)
  -> Silver: MinIO candy-silver/sales (Parquet bersih, transform.py, quality gate)
  -> Gold: MinIO candy-gold + PostgreSQL candy_db (Star Schema + mart views)
  -> KPI Report: outputs/kpi_*.csv
  -> Dashboard: Power BI Desktop

## Orkestrasi Airflow

DAG candy_distributor_pipeline:
extract >> transform >> load >> checks

- extract: CSV ke MinIO Bronze
- transform: Bronze ke Silver (Spark, quality gate)
- load: Silver ke Gold dan PostgreSQL (Star Schema + mart views)
- checks: quality report dan reconciliation

Database terpisah:
- candy_db: data (Star Schema + mart views + raw tables)
- airflow_db: metadata Airflow (dag, task_instance, ab_user, dll)

## Star Schema

- Fact: fact_sales (10.194 baris)
- Dimensions: dim_product (15), dim_factory (5), dim_location (123), dim_date (48 bulan)

## Mart Views

- mart_factory_routes: agregat rute pabrik ke pelanggan (Haversine)
- mart_sales_goals: target vs actual per divisi
- mart_shipments: wide fact (1 baris = 1 transaksi + dimensi + jarak)

## Tools dan Alasan

- Docker: menjalankan PostgreSQL, MinIO, Airflow secara terisolasi
- MinIO: Data Lake (S3-compatible), murah, scalable
- PySpark: transformasi data volume besar (10rb baris + join)
- Parquet: format kolumnar, kompresi, schema tetap, query cepat
- PostgreSQL: Data Warehouse untuk query relasional dan BI
- Airflow: orkestrasi pipeline (dependensi, retry, monitoring)
- Power BI: dashboard interaktif