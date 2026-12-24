import os
import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy.engine import URL
from dotenv import load_dotenv
from src.utils import require_env

load_dotenv()

def run_kpi_report():
    print("=== KPI REPORT: CANDY DISTRIBUTOR ===")

    engine = create_engine(URL.create(
        "postgresql",
        username=require_env("POSTGRES_USER"),
        password=require_env("POSTGRES_PASSWORD"),
        host=require_env("POSTGRES_HOST"),
        port=int(require_env("POSTGRES_PORT")),
        database=require_env("POSTGRES_DB"),
    ))

    # 1. KPI utama
    df = pd.read_sql("SELECT * FROM fact_sales", engine)
    total_revenue = df["sales"].sum()
    total_orders = df["order_id"].nunique()
    aov = total_revenue / total_orders if total_orders > 0 else 0
    total_customers = df["customer_id"].nunique()

    print(f"Total Revenue    : ${total_revenue:,.2f}")
    print(f"Total Orders     : {total_orders:,}")
    print(f"Average Order Value (AOV): ${aov:,.2f}")
    print(f"Total Customers  : {total_customers:,}")

    # 2. Top 5 produk
    top_products = pd.read_sql("""
        SELECT p.product_name, p.division, SUM(f.sales) AS revenue
        FROM fact_sales f
        JOIN dim_product p ON f.fk_product = p.product_id
        GROUP BY p.product_name, p.division
        ORDER BY revenue DESC
        LIMIT 5
    """, engine)
    print("\n=== TOP 5 PRODUCTS BY REVENUE ===")
    print(top_products)

    # 3. Top 5 negara bagian (state)
    top_states = pd.read_sql("""
        SELECT l.loc_state, SUM(f.sales) AS revenue
        FROM fact_sales f
        JOIN dim_location l ON f.fk_location = l.location_id
        GROUP BY l.loc_state
        ORDER BY revenue DESC
        LIMIT 5
    """, engine)
    print("\n=== TOP 5 STATES BY REVENUE ===")
    print(top_states)

    # 4. Revenue per division
    division_revenue = pd.read_sql("""
        SELECT p.division, SUM(f.sales) AS revenue, SUM(f.units) AS units
        FROM fact_sales f
        JOIN dim_product p ON f.fk_product = p.product_id
        GROUP BY p.division
        ORDER BY revenue DESC
    """, engine)
    print("\n=== REVENUE BY DIVISION ===")
    print(division_revenue)

    # 5. Tren bulanan
    monthly = pd.read_sql("""
        SELECT date_trunc('month', f.order_date) AS month,
               SUM(f.sales) AS revenue,
               SUM(f.units) AS units
        FROM fact_sales f
        GROUP BY 1
        ORDER BY 1
    """, engine)
    print("\n=== MONTHLY SALES TREND ===")
    print(monthly)

    # Simpan ke CSV untuk dashboard/presentasi
    os.makedirs("outputs", exist_ok=True)
    top_products.to_csv("outputs/kpi_top_products.csv", index=False)
    top_states.to_csv("outputs/kpi_top_states.csv", index=False)
    division_revenue.to_csv("outputs/kpi_division_revenue.csv", index=False)
    monthly.to_csv("outputs/kpi_monthly_trend.csv", index=False)
    print("\nKPI report disimpan ke folder outputs/.")

if __name__ == "__main__":
    run_kpi_report()