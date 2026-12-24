# US Candy Distributor: End-to-End Sales Analytics Pipeline

Project final Data Engineering — Bootcamp Advance FullStack Bangalore.

Pipeline ETL end-to-end dari 5 file CSV US Candy Distributor ke Star Schema di PostgreSQL, diorkestrasi oleh Apache Airflow, dengan Data Lake MinIO (Medallion: Bronze → Silver → Gold), KPI report, dan dashboard Power BI.

## Teknologi

- Orkestrasi: Apache Airflow 2.9.3 (Docker)
- Data Lake: MinIO (S3-compatible) — bucket candy-bronze, candy-silver, candy-gold
- Transformasi: PySpark 3.5.1
- Data Warehouse: PostgreSQL 15 (candy_db)
- Metadata Airflow: PostgreSQL 15 (airflow_db)
- Dashboard: Power BI Desktop
- Container: Docker dan Docker Compose

## Struktur Folder

- data/source/ : 5 CSV mentah
- db/init.sql : skema awal PostgreSQL
- dags/candy_pipeline_dag.py : DAG Airflow
- src/utils.py : koneksi MinIO dan PostgreSQL
- src/extract.py : CSV ke MinIO Bronze
- src/transform.py : Bronze ke Silver (Spark, quality gate)
- src/load.py : Silver ke Gold dan PostgreSQL (Star Schema + mart views)
- src/checks.py : quality report dan reconciliation
- src/kpi_report.py : KPI summary
- src/pipeline.py : entry point
- docs/DATA_CONTRACT.md
- docs/ARCHITECTURE.md
- docs/RUNBOOK.md
- outputs/ : quality_report.csv, reconciliation.csv, kpi_*.csv
- docker-compose.yml : PostgreSQL dan MinIO
- docker-compose.airflow.yml : Airflow (init, webserver, scheduler)
- Dockerfile.airflow : Airflow + Java 17 + procps
- requirements.txt
- .env.example

## Cara Menjalankan

1. Salin `.env.example` menjadi `.env`, lalu isi semua nilai `change-me`:
   ```bash
   cp .env.example .env
   ```

2. Nyalakan infrastruktur inti:
   docker compose up -d

3. Nyalakan Airflow:
   docker compose -f docker-compose.airflow.yml up -d

Tunggu 1-2 menit sampai candy_airflow_init selesai, lalu webserver dan scheduler Up.

4. Buka Airflow UI di http://127.0.0.1:8080
   Login menggunakan `AIRFLOW_ADMIN_USERNAME` dan `AIRFLOW_ADMIN_PASSWORD` dari `.env`.

5. Trigger DAG candy_distributor_pipeline.

5. Jalankan pipeline dari Windows (opsional):
   python -m src.pipeline

6. Jalankan KPI report:
   python -m src.kpi_report

## Output

- outputs/quality_report.csv
- outputs/reconciliation.csv
- outputs/kpi_top_products.csv
- outputs/kpi_top_states.csv
- outputs/kpi_division_revenue.csv
- outputs/kpi_monthly_trend.csv
- Tabel Star Schema di candy_db: fact_sales, dim_product, dim_factory, dim_location, dim_date
- Mart views: mart_factory_routes, mart_sales_goals, mart_shipments
- Raw tables: raw_targets, raw_factories, raw_products, raw_sales, raw_uszips

## Arsitektur Medallion

CSV (data/source) -> Bronze (MinIO candy-bronze/raw) -> Silver (MinIO candy-silver/sales, Parquet bersih) -> Gold (MinIO candy-gold + PostgreSQL candy_db) -> KPI Report -> Dashboard Power BI.

## Catatan

- Database terpisah: candy_db untuk data, airflow_db untuk metadata Airflow.
- Idempotent: mode overwrite di Spark dan if_exists replace di PostgreSQL.
- Quality gate: Units > 0, Sales >= 0, Product ID not null, Order Date not null, Division in Chocolate, Sugar, Other.
- Reconciliation: total_orders dan total_revenue PASS dengan diff 0.