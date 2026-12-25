import os
import json
import uuid
import time
import random
from collections import deque
from datetime import datetime, timezone, timedelta

from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("TOPIC_ORDERS", "orders")
EPS_MIN = float(os.getenv("GENERATOR_EPS_MIN", "5"))
EPS_MAX = float(os.getenv("GENERATOR_EPS_MAX", "20"))

CITIES = ["Moscow", "SPb", "Kazan", "Novosibirsk", "Ekaterinburg"]
CUSTOMERS = list(range(1, 101))
PRODUCTS = [f"p{i}" for i in range(1, 51)]


def make_event():
    items = []
    total = 0.0
    for _ in range(random.randint(1, 4)):
        qty = random.randint(1, 3)
        price = round(random.uniform(100, 5000), 2)
        items.append({
            "product_id": random.choice(PRODUCTS),
            "qty": qty,
            "price": price,
        })
        total += qty * price
    return {
        "order_id": str(uuid.uuid4()),
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "customer_id": random.choice(CUSTOMERS),
        "items": items,
        "total": round(total, 2),
        "city": random.choice(CITIES),
    }


def main():
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    recent = deque(maxlen=100)
    seen_ids = set()
    revenue_unique = 0.0
    dup_count = 0
    late_count = 0
    broken_count = 0

    def send(event_or_none, key, value):
        p.produce(TOPIC, key=key, value=value)

    def send_valid(ev, is_late=False):
        nonlocal revenue_unique, late_count
        p.produce(
            TOPIC,
            key=str(ev["customer_id"]).encode(),
            value=json.dumps(ev).encode(),
        )
        if is_late:
            late_count += 1
        if ev["order_id"] not in seen_ids:
            seen_ids.add(ev["order_id"])
            revenue_unique += ev["total"]
        recent.append(ev)

    try:
        while True:
            r = random.random()

            if r < 0.005:
                # 0.5% битых
                kind = random.choice(["invalid_json", "missing_field"])
                if kind == "invalid_json":
                    p.produce(TOPIC, key=b"0", value=b"{not valid json")
                else:
                    ev = make_event()
                    ev.pop("city", None)
                    p.produce(
                        TOPIC,
                        key=str(ev["customer_id"]).encode(),
                        value=json.dumps(ev).encode(),
                    )
                broken_count += 1

            elif r < 0.015 and recent:
                # 1% дублей
                ev = random.choice(list(recent))
                p.produce(
                    TOPIC,
                    key=str(ev["customer_id"]).encode(),
                    value=json.dumps(ev).encode(),
                )
                dup_count += 1

            elif r < 0.035:
                # 2% опоздавших (event_ts 1-3 минуты назад)
                ev = make_event()
                delay = random.uniform(60, 180)
                ev["event_ts"] = (
                    datetime.now(timezone.utc) - timedelta(seconds=delay)
                ).isoformat()
                send_valid(ev, is_late=True)

            else:
                send_valid(make_event(), is_late=False)

            p.poll(0)
            time.sleep(random.uniform(1 / EPS_MAX, 1 / EPS_MIN))

    except KeyboardInterrupt:
        print("\n--- producer summary ---")
        print(f"unique valid events: {len(seen_ids)}")
        print(f"unique valid revenue: {revenue_unique:.2f}")
        print(f"duplicates sent: {dup_count}")
        print(f"late sent: {late_count}")
        print(f"broken sent: {broken_count}")
    finally:
        p.flush()


if __name__ == "__main__":
    main()