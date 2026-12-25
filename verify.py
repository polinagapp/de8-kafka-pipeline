import os
import psycopg
from dotenv import load_dotenv

load_dotenv()
conn = psycopg.connect(os.getenv("POSTGRES_DSN"))

with conn.cursor() as cur:
    cur.execute("SELECT COUNT(*), COALESCE(SUM(total), 0) FROM orders_raw")
    raw_n, raw_sum = cur.fetchone()
    cur.execute("SELECT COUNT(*), COALESCE(SUM(revenue), 0) FROM agg_orders_1m")
    agg_n, agg_sum = cur.fetchone()
    cur.execute("SELECT COUNT(*), COALESCE(SUM(total), 0) FROM orders_late")
    late_n, late_sum = cur.fetchone()
    cur.execute(
        "SELECT processed_total, duplicates_total, dlq_total, late_total "
        "FROM pipeline_metrics WHERE id = 1"
    )
    p, d, q, l = cur.fetchone()

print(f"orders_raw:    count={raw_n}, revenue={raw_sum}")
print(f"agg_orders_1m: windows={agg_n}, revenue={agg_sum}")
print(f"orders_late:   count={late_n}, revenue={late_sum}")
print(f"metrics:       processed={p}, duplicates={d}, dlq={q}, late={l}")
print()
print(f"raw == agg:    {abs(float(raw_sum) - float(agg_sum)) < 0.01}")
print(f"raw + late:    {float(raw_sum) + float(late_sum):.2f}")