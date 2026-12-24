import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, trim
from dotenv import load_dotenv
from src.utils import get_spark_hostname, require_env

load_dotenv()

os.environ['SPARK_LOCAL_HOSTNAME'] = get_spark_hostname()
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['SPARK_LOCAL_IP'] = '0.0.0.0'

def run_transform():
    print("2. Memulai Transform (Bronze -> Silver)...")
    spark = (
        SparkSession.builder
        .appName("CandyTransform")
        .master("local[1]")
        .config("spark.driver.port", "7001")
        .config("spark.driver.blockManager.port", "7002")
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
        "fs.s3a.endpoint", require_env('MINIO_ENDPOINT')
    )
    spark._jsc.hadoopConfiguration().set(
        "fs.s3a.access.key", require_env('MINIO_ACCESS_KEY')
    )
    spark._jsc.hadoopConfiguration().set(
        "fs.s3a.secret.key", require_env('MINIO_SECRET_KEY')
    )
    spark._jsc.hadoopConfiguration().set("fs.s3a.path.style.access", "true")

    # Baca sales dari Bronze
    sales = spark.read.csv(
        "s3a://candy-bronze/raw/Candy_Sales.csv",
        header=True,
        inferSchema=True
    )

    # Konversi tanggal
    sales = sales.withColumn("Order Date", to_date(col("Order Date"), "yyyy-MM-dd")) \
                 .withColumn("Ship Date", to_date(col("Ship Date"), "yyyy-MM-dd"))

    # Bersihkan string
    sales = sales.withColumn("Division", trim(col("Division"))) \
                 .withColumn("Product ID", trim(col("Product ID")))

    # Quality gate
    valid_divisions = ["Chocolate", "Sugar", "Other"]
    df_valid = sales.filter(
        (col("Units") > 0) &
        (col("Sales") >= 0) &
        (col("Product ID").isNotNull()) &
        (col("Order Date").isNotNull()) &
        (col("Division").isin(valid_divisions))
    )

    df_invalid = sales.subtract(df_valid)

    df_valid.write.mode("overwrite").parquet("s3a://candy-silver/sales/")
    df_invalid.write.mode("overwrite").parquet("s3a://candy-silver/quarantine_sales/")

    print(f"   Valid rows: {df_valid.count()}, Invalid rows: {df_invalid.count()}")
    print("Transform selesai.")
    spark.stop()

if __name__ == "__main__":
    run_transform()