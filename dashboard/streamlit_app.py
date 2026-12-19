"""WarehouseFlow business dashboard reading live PostgreSQL marts."""
import os

import pandas as pd
import psycopg2
import streamlit as st

st.set_page_config(page_title="WarehouseFlow Analytics", layout="wide")


def connect():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "db"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=os.getenv("DB_NAME", "warehouse"),
        user=os.getenv("DB_USER", "warehouse"),
        password=os.getenv("DB_PASSWORD", "warehouse"),
        connect_timeout=5,
    )


@st.cache_data(ttl=10)
def load(table):
    conn = connect()
    try:
        return pd.read_sql_query(f"SELECT * FROM marts.{table}", conn)
    finally:
        conn.close()


st.title("WarehouseFlow — Synthetic Retail Analytics Warehouse")
st.caption("PostgreSQL 17 · Apache Airflow 2.10 · dbt Core 1.9 · synthetic data · star schema with SCD Type 2 customers")

try:
    monthly = load("mart_monthly_revenue")
    daily = load("mart_daily_revenue")
    aov = load("mart_average_order_value")
    repeat = load("mart_repeat_purchase_rate")
    products = load("mart_product_performance")
    regional = load("mart_regional_sales")
    cohorts = load("mart_customer_cohorts")
    retention = load("mart_customer_retention")
except Exception as exc:  # noqa: BLE001
    st.error(f"Warehouse is not available yet: {exc}")
    st.stop()

if monthly.empty:
    st.warning("Marts are empty. Run the Airflow pipeline first.")
    st.stop()

gross = monthly["gross_revenue_cents"].sum() / 100
refunds = monthly["refund_cents"].sum() / 100
net = monthly["net_revenue_cents"].sum() / 100
cols = st.columns(4)
cols[0].metric("Gross revenue", f"${gross:,.2f}")
cols[1].metric("Refunds", f"${refunds:,.2f}")
cols[2].metric("Net revenue", f"${net:,.2f}")
cols[3].metric("Average order value", f"${aov['average_order_value_cents'].iloc[0] / 100:,.2f}")

cols = st.columns(3)
cols[0].metric("Orders", f"{int(aov['order_count'].iloc[0]):,}")
cols[1].metric("Repeat purchase rate", f"{repeat['repeat_purchase_rate'].iloc[0] * 100:.1f}%")
cols[2].metric("Purchasing customers", f"{int(repeat['purchasing_customers'].iloc[0]):,}")

st.subheader("Monthly revenue (gross, refunds, net)")
chart = monthly.set_index("revenue_month")[["gross_revenue_cents", "refund_cents", "net_revenue_cents"]] / 100
st.bar_chart(chart)
st.dataframe(monthly, use_container_width=True)

st.subheader("Daily net revenue")
daily_chart = daily.set_index("revenue_date")[["net_revenue_cents"]] / 100
st.line_chart(daily_chart)

st.subheader("Regional sales")
st.dataframe(regional, use_container_width=True)

st.subheader("Product performance (top 10 by item revenue)")
top = products.sort_values("item_revenue_cents", ascending=False).head(10)
st.dataframe(top, use_container_width=True)

st.subheader("Customer cohorts")
st.dataframe(cohorts, use_container_width=True)
st.dataframe(retention, use_container_width=True)
