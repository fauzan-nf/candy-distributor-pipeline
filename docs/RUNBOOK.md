# Runbook: US Candy Distributor Pipeline

## Cara Menjalankan

1. Nyalakan infrastruktur inti:
   docker compose up -d

2. Nyalakan Airflow:
   docker compose -f docker-compose.airflow.yml up -d

3. Buka Airflow UI di http://localhost:8080 (admin / admin)

4. Trigger DAG candy_distributor_pipeline

5. Jalankan pipeline dari Windows (opsional):
   python -m src.pipeline

## Troubleshooting

- NoSuchBucket: bucket MinIO belum ada. Buat candy-bronze, candy-silver, candy-gold di MinIO UI.
- Invalid Spark URL: hostname Windows mengandung garis bawah. Set SPARK_LOCAL_HOSTNAME=localhost.
- ps command not found: container Airflow tidak punya procps. Install procps di Dockerfile.airflow.
- JAVA_HOME is not set: Java belum ada di container Airflow. Install openjdk-17-jre-headless di Dockerfile.airflow.
- Cannot find endpoint spark://...: Spark Driver bind ke alamat salah. Set spark.driver.host dan spark.driver.bindAddress=0.0.0.0.
- could not translate host name host.docker.internal: container tidak bisa resolve host. Gunakan candy_pg atau minio (nama container di network yang sama).
- cannot drop table because other objects depend on it: view bergantung pada tabel. Jalankan DROP VIEW ... CASCADE sebelum to_sql if_exists replace.
- function round(double precision, integer) does not exist: PostgreSQL ROUND hanya untuk numeric. CAST ke numeric sebelum ROUND.
- column t.division does not exist: nama kolom raw_targets huruf besar. Gunakan t."Division" dengan kutip ganda.

## Recovery

- Jika load gagal karena view dependensi: drop view dengan CASCADE, lalu jalankan ulang load.
- Jika airflow_db hilang: CREATE DATABASE airflow_db OWNER candy; lalu jalankan ulang Airflow.
- Jika pipeline gagal di tengah: jalankan ulang python -m src.pipeline (idempotent).

## Reconciliation

outputs/reconciliation.csv menunjukkan total_orders dan total_revenue PASS dengan diff 0 antara source (PostgreSQL) dan lake (MinIO).