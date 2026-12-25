import os
import json
import logging
from datetime import datetime, timezone, timedelta

import psycopg
from confluent_kafka import Consumer, Producer, KafkaError
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_ORDERS = os.getenv("TOPIC_ORDERS", "orders")
TOPIC_DLQ = os.getenv("TOPIC_DLQ", "orders_dlq")
GROUP = os.getenv("CONSUMER_GROUP", "de8-orders-consumer")
DSN = os.getenv("POSTGRES_DSN")
ALLOWED_LATENESS = int(os.getenv("ALLOWED_LATENESS_SECONDS", "120"))

REQUIRED_FIELDS = ["order_id", "event_ts", "customer_id", "items", "total", "city"]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("consumer")

AGG_UPSERT_SQL = """
INSERT INTO agg_orders_1m (window_start, order_count, revenue, avg_order_value, top3_products)
SELECT
    %s::timestamptz,
    COUNT(*),
    COALESCE(SUM(total), 0),
    COALESCE(AVG(total), 0),
    (
        SELECT COALESCE(
            jsonb_agg(jsonb_build_object('product_id', product_id, 'qty', qty) ORDER BY qty DESC),
            '[]'::jsonb
        )
        FROM (
            SELECT item->>'product_id' AS product_id,
                   SUM((item->>'qty')::int) AS qty
            FROM orders_raw o, jsonb_array_elements(o.items) AS item
            WHERE date_trunc('minute', o.event_ts) = %s::timestamptz
            GROUP BY 1
            ORDER BY 2 DESC
            LIMIT 3
        ) t
    )
FROM orders_raw
WHERE date_trunc('minute', event_ts) = %s::timestamptz
ON CONFLICT (window_start) DO UPDATE SET
    order_count = EXCLUDED.order_count,
    revenue = EXCLUDED.revenue,
    avg_order_value = EXCLUDED.avg_order_value,
    top3_products = EXCLUDED.top3_products
"""


def parse_iso(s: str) -> datetime:
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    return datetime.fromisoformat(s)


def validate(event):
    if not isinstance(event, dict):
        return "not_object"
    for f in REQUIRED_FIELDS:
        if f not in event:
            return f"missing_field:{f}"
    try:
        parse_iso(event["event_ts"])
    except Exception:
        return "invalid_event_ts"
    if not isinstance(event["customer_id"], int):
        return "invalid_customer_id"
    if not isinstance(event["items"], list) or not event["items"]:
        return "invalid_items"
    if not isinstance(event["total"], (int, float)):
        return "invalid_total"
    if not isinstance(event["city"], str):
        return "invalid_city"
    return None


def send_dlq(dlq, raw_bytes, reason):
    payload = json.dumps({
        "raw": raw_bytes.decode("utf-8", errors="replace"),
        "reason": reason,
    }).encode()
    dlq.produce(TOPIC_DLQ, value=payload)
    dlq.flush()


def process_message(conn, dlq, msg):
    raw = msg.value()

    try:
        event = json.loads(raw.decode("utf-8"))
    except Exception as e:
        send_dlq(dlq, raw, f"invalid_json:{e}")
        with conn.cursor() as cur:
            cur.execute("UPDATE pipeline_metrics SET dlq_total = dlq_total + 1 WHERE id = 1")
            conn.commit()
        return "dlq"

    err = validate(event)
    if err:
        send_dlq(dlq, raw, err)
        with conn.cursor() as cur:
            cur.execute("UPDATE pipeline_metrics SET dlq_total = dlq_total + 1 WHERE id = 1")
            conn.commit()
        return "dlq"

    oid = event["order_id"]
    event_ts = parse_iso(event["event_ts"])
    window_start = event_ts.replace(second=0, microsecond=0)
    window_end = window_start + timedelta(minutes=1)
    now = datetime.now(timezone.utc)
    is_late = now > window_end + timedelta(seconds=ALLOWED_LATENESS)

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1 FROM orders_raw WHERE order_id = %s
            UNION
            SELECT 1 FROM orders_late WHERE order_id = %s
            """,
            (oid, oid),
        )
        if cur.fetchone():
            cur.execute("UPDATE pipeline_metrics SET duplicates_total = duplicates_total + 1 WHERE id = 1")
            conn.commit()
            return "dup"

        if is_late:
            cur.execute(
                "INSERT INTO orders_late (order_id, event_ts, total) VALUES (%s, %s, %s)",
                (oid, event_ts, event["total"]),
            )
            cur.execute("UPDATE pipeline_metrics SET late_total = late_total + 1 WHERE id = 1")
            conn.commit()
            return "late"

        cur.execute(
            """
            INSERT INTO orders_raw (order_id, event_ts, customer_id, items, total, city)
            VALUES (%s, %s, %s, %s::jsonb, %s, %s)
            """,
            (
                oid,
                event_ts,
                event["customer_id"],
                json.dumps(event["items"]),
                event["total"],
                event["city"],
            ),
        )
        cur.execute(AGG_UPSERT_SQL, (window_start, window_start, window_start))
        cur.execute("UPDATE pipeline_metrics SET processed_total = processed_total + 1 WHERE id = 1")
        conn.commit()
        return "ok"


def make_conn():
    conn = psycopg.connect(DSN)
    with conn.cursor() as cur:
        cur.execute("SET timezone = 'UTC'")
        conn.commit()
    return conn


def main():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC_ORDERS])

    dlq = Producer({"bootstrap.servers": BOOTSTRAP})
    conn = make_conn()

    stats = {"ok": 0, "dup": 0, "dlq": 0, "late": 0}

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                log.error(f"Kafka error: {msg.error()}")
                continue

            result = process_message(conn, dlq, msg)
            stats[result] += 1

            consumer.commit(message=msg, asynchronous=False)

            total = sum(stats.values())
            if total % 50 == 0:
                log.info(
                    f"processed={stats['ok']} dup={stats['dup']} "
                    f"dlq={stats['dlq']} late={stats['late']}"
                )
    except KeyboardInterrupt:
        log.info(f"stopping. {stats}")
    finally:
        consumer.close()
        dlq.flush()
        conn.close()


if __name__ == "__main__":
    main()