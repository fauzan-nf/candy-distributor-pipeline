import pandas as pd
import os
from src.utils import get_pg

def run_checks():
    print("4. Memulai Quality Check & Reconciliation...")
    os.makedirs("outputs", exist_ok=True)

    # --- 1. QUALITY REPORT ---
    raw = pd.read_csv("data/source/Candy_Sales.csv")
    raw_count = len(raw)

    order_dates = pd.to_datetime(raw["Order Date"], format="%Y-%m-%d", errors="coerce")
    valid = raw[
        (raw["Units"] > 0)
        & (raw["Sales"] >= 0)
        & raw["Product ID"].notna()
        & order_dates.notna()
        & raw["Division"].isin(["Chocolate", "Sugar", "Other"])
    ]
    valid_count = len(valid)
    rejected_count = raw_count - valid_count

    pd.DataFrame({
        "metric": ["total_raw_rows", "valid_rows", "rejected_rows"],
        "value": [raw_count, valid_count, rejected_count]
    }).to_csv("outputs/quality_report.csv", index=False)
    print("    outputs/quality_report.csv dibuat.")

    # --- 2. RECONCILIATION ---
    conn = get_pg()
    df_source = pd.read_sql(
        "SELECT COUNT(*) AS total_orders, SUM(sales) AS total_revenue FROM fact_sales;",
        conn
    )
    conn.close()

    source_orders = int(df_source["total_orders"][0])
    source_revenue = round(float(df_source["total_revenue"][0]), 2)

    lake_orders = int(valid_count)
    lake_revenue = round(float(valid["Sales"].sum()), 2)

    diff_orders = source_orders - lake_orders
    diff_revenue = round(source_revenue - lake_revenue, 2)

    status_orders = "PASS" if abs(diff_orders) == 0 else "FAIL"
    status_revenue = "PASS" if abs(diff_revenue) < 1.0 else "FAIL"

    pd.DataFrame({
        "metric": ["total_orders", "total_revenue"],
        "source_value": [source_orders, source_revenue],
        "lake_value": [lake_orders, lake_revenue],
        "diff": [diff_orders, diff_revenue],
        "status": [status_orders, status_revenue]
    }).to_csv("outputs/reconciliation.csv", index=False)
    print("    outputs/reconciliation.csv dibuat.")
    print(pd.read_csv("outputs/reconciliation.csv"))

if __name__ == "__main__":
    run_checks()