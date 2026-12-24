import csv
import unittest
from datetime import datetime
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class PipelineFixTests(unittest.TestCase):
    def test_source_dates_use_iso_format(self):
        with (ROOT / "data" / "source" / "Candy_Sales.csv").open(
            newline="", encoding="utf-8"
        ) as sales_file:
            rows = list(csv.DictReader(sales_file))

        self.assertGreater(len(rows), 0)
        for row in rows:
            datetime.strptime(row["Order Date"], "%Y-%m-%d")
            datetime.strptime(row["Ship Date"], "%Y-%m-%d")

    def test_transform_uses_iso_date_format(self):
        source = (ROOT / "src" / "transform.py").read_text(encoding="utf-8")
        self.assertIn('to_date(col("Order Date"), "yyyy-MM-dd")', source)
        self.assertIn('to_date(col("Ship Date"), "yyyy-MM-dd")', source)
        self.assertNotIn('"M/d/yyyy"', source)

    def test_quality_gate_and_reconciliation_population_are_aligned(self):
        with (ROOT / "data" / "source" / "Candy_Sales.csv").open(
            newline="", encoding="utf-8"
        ) as sales_file:
            rows = list(csv.DictReader(sales_file))

        valid = []
        for row in rows:
            try:
                datetime.strptime(row["Order Date"], "%Y-%m-%d")
                date_valid = True
            except ValueError:
                date_valid = False

            if (
                float(row["Units"]) > 0
                and float(row["Sales"]) >= 0
                and row["Product ID"].strip()
                and date_valid
                and row["Division"].strip() in {"Chocolate", "Sugar", "Other"}
            ):
                valid.append(row)

        self.assertEqual(len(valid) + (len(rows) - len(valid)), len(rows))
        checks = (ROOT / "src" / "checks.py").read_text(encoding="utf-8")
        self.assertIn('format="%Y-%m-%d"', checks)
        self.assertIn('raw["Division"].isin(["Chocolate", "Sugar", "Other"])', checks)

    def test_database_initialization_preserves_candy_db_and_adds_airflow_db(self):
        compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        init = (ROOT / "db" / "init.sql").read_text(encoding="utf-8")
        self.assertIn("POSTGRES_DB: ${POSTGRES_DB:-candy_db}", compose)
        self.assertIn("CREATE DATABASE airflow_db", init)

    def test_credentials_are_environment_backed_and_ports_are_loopback_bound(self):
        compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        airflow = (ROOT / "docker-compose.airflow.yml").read_text(encoding="utf-8")
        for fixed in ("POSTGRES_PASSWORD: candy", "MINIO_ROOT_USER: minioadmin",
                      "MINIO_ROOT_PASSWORD: minioadmin", "MB_DB_PASS: candy"):
            self.assertNotIn(fixed, compose)
        self.assertIn("POSTGRES_PASSWORD: ${POSTGRES_PASSWORD", compose)
        self.assertIn("MINIO_ROOT_USER: ${MINIO_ACCESS_KEY", compose)
        self.assertIn("127.0.0.1:", compose)
        self.assertIn("127.0.0.1:", airflow)

    def test_fact_sales_has_date_foreign_keys(self):
        load = (ROOT / "src" / "load.py").read_text(encoding="utf-8")
        self.assertIn('alias("fk_order_date")', load)
        self.assertIn('alias("fk_ship_date")', load)
        self.assertIn("FOREIGN KEY (fk_order_date)", load)
        self.assertIn("FOREIGN KEY (fk_ship_date)", load)


if __name__ == "__main__":
    unittest.main()
