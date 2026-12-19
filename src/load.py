import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_date, monotonically_increasing_id,
    year, month, dayofmonth, date_format
)
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
from src.utils import get_spark_hostname

load_dotenv()

os.environ['SPARK_LOCAL_HOSTNAME'] = get_spark_hostname()
os.environ['PYSPARK_PYTHON'] = sys.executable


def run_load():
    print("3. Memulai Load (Silver -> Gold & PostgreSQL)...")

    spark = (
        SparkSession.builder
        .appName("CandyLoad")
        .master("local[1]")
        .config("spark.driver.host", get_spark_hostname())
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262")
        .getOrCreate()
    )

    spark._jsc.hadoopConfiguration().set(
        "fs.s3a.endpoint", os.getenv('MINIO_ENDPOINT', 'http://localhost:9000')
    )
    spark._jsc.hadoopConfiguration().set(
        "fs.s3a.access.key", os.getenv('MINIO_ACCESS_KEY', 'minioadmin')
    )
    spark._jsc.hadoopConfiguration().set(
        "fs.s3a.secret.key", os.getenv('MINIO_SECRET_KEY', 'minioadmin')
    )
    spark._jsc.hadoopConfiguration().set("fs.s3a.path.style.access", "true")

    # --- ENGINE DIBUAT DI ATAS ---
    engine = create_engine(
        f"postgresql://{os.getenv('POSTGRES_USER')}:{os.getenv('POSTGRES_PASSWORD')}"
        f"@{os.getenv('POSTGRES_HOST')}:{os.getenv('POSTGRES_PORT')}/{os.getenv('POSTGRES_DB')}"
    )

    # --- DROP VIEW YANG BERGANTUNG PADA TABEL (agar replace aman) ---
    with engine.connect() as conn:
        conn.execute(text("DROP TABLE IF EXISTS raw_targets CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS raw_factories CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS raw_products CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS raw_sales CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS raw_uszips CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS dim_product CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS dim_factory CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS dim_location CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS dim_date CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS fact_sales CASCADE;"))

    # --- BACA DATA ---
    sales = spark.read.parquet("s3a://candy-silver/sales/")
    products = spark.read.csv("s3a://candy-bronze/raw/Candy_Products.csv", header=True, inferSchema=True)
    factories = spark.read.csv("s3a://candy-bronze/raw/Candy_Factories.csv", header=True, inferSchema=True)
    uszips = spark.read.csv("s3a://candy-bronze/raw/uszips.csv", header=True, inferSchema=True)
    targets = spark.read.csv("s3a://candy-bronze/raw/Candy_Targets.csv", header=True, inferSchema=True)

    # --- TULIS RAW TABLES ---
    print("   Menulis raw tables ke PostgreSQL...")
    targets.toPandas().to_sql("raw_targets", engine, if_exists="replace", index=False)
    factories.toPandas().to_sql("raw_factories", engine, if_exists="replace", index=False)
    products.toPandas().to_sql("raw_products", engine, if_exists="replace", index=False)
    sales.toPandas().to_sql("raw_sales", engine, if_exists="replace", index=False)
    uszips.toPandas().to_sql("raw_uszips", engine, if_exists="replace", index=False)
    print("   Raw tables selesai ditulis.")

    # --- DIM PRODUCT ---
    dim_product = products.select(
        col("Product ID").alias("product_id"),
        col("Product Name").alias("product_name"),
        col("Division").alias("division"),
        col("Factory").alias("factory_name"),
        col("Unit Price").alias("unit_price"),
        col("Unit Cost").alias("unit_cost")
    ).dropDuplicates(["product_id"])

    # --- DIM FACTORY ---
    dim_factory = factories.select(
        col("Factory").alias("factory_name"),
        col("Latitude").alias("latitude"),
        col("Longitude").alias("longitude")
    ).dropDuplicates(["factory_name"])

    # --- DIM LOCATION ---
    sales_locations = sales.select(
        col("City").alias("loc_city"),
        col("State/Province").alias("loc_state"),
        col("Postal Code").alias("loc_postal_code"),
        col("Region").alias("loc_region"),
        col("Country/Region").alias("loc_country")
    ).dropDuplicates()

    uszips_clean = uszips.select(
        col("zip").cast("string").alias("loc_postal_code"),
        col("lat").alias("latitude"),
        col("lng").alias("longitude"),
        col("state_id").alias("state_id")
    )

    dim_location = sales_locations.join(
        uszips_clean, on="loc_postal_code", how="left"
    ).withColumn("location_id", monotonically_increasing_id()) \
     .select("location_id", "loc_city", "loc_state", "loc_postal_code",
             "loc_region", "loc_country", "latitude", "longitude", "state_id")

    # --- DIM DATE ---
    order_dates = sales.select(to_date(col("Order Date")).alias("date")).distinct()
    ship_dates = sales.select(to_date(col("Ship Date")).alias("date")).distinct()
    dim_date = (
        order_dates.union(ship_dates).distinct()
        .withColumn("date_id", monotonically_increasing_id())
        .withColumn("year", year(col("date")))
        .withColumn("month", month(col("date")))
        .withColumn("day", dayofmonth(col("date")))
        .withColumn("year_month", date_format(col("date"), "yyyy-MM"))
    )

    # --- FACT SALES ---
    fact_sales = sales.join(
        dim_product, sales["Product ID"] == dim_product["product_id"], "left"
    ).join(
        dim_location,
        (sales["City"] == dim_location["loc_city"]) &
        (sales["State/Province"] == dim_location["loc_state"]) &
        (sales["Postal Code"] == dim_location["loc_postal_code"]),
        "left"
    ).select(
        sales["Row ID"].alias("row_id"),
        sales["Order ID"].alias("order_id"),
        sales["Order Date"].alias("order_date"),
        sales["Ship Date"].alias("ship_date"),
        sales["Ship Mode"].alias("ship_mode"),
        sales["Customer ID"].alias("customer_id"),
        sales["City"].alias("city"),
        sales["State/Province"].alias("state"),
        sales["Postal Code"].alias("postal_code"),
        sales["Region"].alias("region"),
        sales["Product ID"].alias("product_id"),
        sales["Units"].alias("units"),
        sales["Sales"].alias("sales"),
        sales["Gross Profit"].alias("gross_profit"),
        sales["Cost"].alias("cost"),
        dim_product["product_id"].alias("fk_product"),
        dim_location["location_id"].alias("fk_location")
    )

    # --- SIMPAN KE GOLD (MinIO) ---
    dim_product.write.mode("overwrite").parquet("s3a://candy-gold/dim_product/")
    dim_factory.write.mode("overwrite").parquet("s3a://candy-gold/dim_factory/")
    dim_location.write.mode("overwrite").parquet("s3a://candy-gold/dim_location/")
    dim_date.write.mode("overwrite").parquet("s3a://candy-gold/dim_date/")
    fact_sales.write.mode("overwrite").parquet("s3a://candy-gold/fact_sales/")

    # --- LOAD KE POSTGRESQL ---
    dim_product.toPandas().to_sql("dim_product", engine, if_exists="replace", index=False)
    dim_factory.toPandas().to_sql("dim_factory", engine, if_exists="replace", index=False)
    dim_location.toPandas().to_sql("dim_location", engine, if_exists="replace", index=False)
    dim_date.toPandas().to_sql("dim_date", engine, if_exists="replace", index=False)
    fact_sales.toPandas().to_sql("fact_sales", engine, if_exists="replace", index=False)

    # --- BUAT ULANG VIEW (MART) ---
    with engine.connect() as conn:
        conn.execute(text("""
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
        """))

        conn.execute(text("""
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
        """))

        conn.execute(text("""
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
        """))

    print("Load selesai. Star Schema + mart views dibuat.")
    spark.stop()


if __name__ == "__main__":
    run_load()