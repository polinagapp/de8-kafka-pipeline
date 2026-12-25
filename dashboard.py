import os
import pandas as pd
import psycopg
import streamlit as st
from dotenv import load_dotenv
from streamlit_autorefresh import st_autorefresh

load_dotenv()
DSN = os.getenv("POSTGRES_DSN")

st.set_page_config(page_title="DE-8 dashboard", layout="wide")
st_autorefresh(interval=5000, key="refresh")


@st.cache_resource
def get_conn():
    return psycopg.connect(DSN)


def q(sql):
    return pd.read_sql(sql, get_conn())


st.title("Orders pipeline — real time")

agg = q(
    "SELECT window_start, order_count, revenue, avg_order_value "
    "FROM agg_orders_1m ORDER BY window_start DESC LIMIT 30"
).sort_values("window_start")

metrics = q("SELECT * FROM pipeline_metrics WHERE id = 1").iloc[0]
total = int(
    metrics.processed_total
    + metrics.duplicates_total
    + metrics.dlq_total
    + metrics.late_total
)
dup_share = metrics.duplicates_total / total * 100 if total else 0
dlq_share = metrics.dlq_total / total * 100 if total else 0

c1, c2, c3, c4 = st.columns(4)
c1.metric("Processed", int(metrics.processed_total))
c2.metric("Dup share, %", f"{dup_share:.2f}")
c3.metric("DLQ share, %", f"{dlq_share:.2f}")
c4.metric("Late", int(metrics.late_total))

st.subheader("Revenue per minute")
st.line_chart(agg.set_index("window_start")["revenue"])

st.subheader("Orders and revenue per minute")
st.dataframe(agg, use_container_width=True)