import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

import psycopg2
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB"),
    "user": os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
}

KAFKA_CONF = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
}
TOPIC_NAME = "customer-feedback"

POSITIVE_COMMENTS = [
    "Fast delivery and the {category} works great out of the box.",
    "Arrived right on schedule, packaging was neat and secure.",
    "Very smooth experience, no issues with setup or billing.",
    "Delivered earlier than promised. Really happy with the purchase.",
    "Great quality and quick shipping. Would order again.",
]

DAMAGED_MISMATCH_COMMENTS = [
    "Delivered on time, but the {category} box was crushed and the screen is cracked.",
    "Carrier arrived on schedule, however the item arrived damaged and won't power on.",
    "Packaging was torn open and missing the power adapter. Need a replacement.",
    "Received on time, but this unit is clearly defective out of the box.",
    "Box looked dropped during transit. Product has a deep dent on the side.",
]

LATE_COMMENTS = [
    "Order arrived days past the promised delivery date with zero tracking updates.",
    "Terrible shipping delay. Support kept telling me to wait another 24 hours.",
    "Way too slow. Paid for standard delivery and waited almost a week late.",
    "Tracking was stuck in transit for days. Very frustrating delivery experience.",
]

CANCELLED_COMMENTS = [
    "My order was cancelled after it already shipped and my refund is still pending.",
    "Unacceptable—cancelled without explanation after waiting days for delivery.",
    "Support couldn't tell me why my shipment was cancelled. Switching to another store.",
]


def delivery_report(err, msg):
    if err is not None:
        print(f"[KAFKA ERROR] {err}")


def fetch_recent_completed_orders(cur, processed_orders):
    cur.execute(
        """
        SELECT o.order_id, o.customer_id, o.product_category, s.delivery_status
        FROM orders o
        JOIN shipments s ON o.order_id = s.order_id
        WHERE s.delivery_status IN ('DELIVERED_ON_TIME', 'DELIVERED_LATE', 'CANCELLED')
        ORDER BY s.updated_at DESC
        LIMIT 30
        """
    )
    rows = cur.fetchall()
    return [row for row in rows if row[0] not in processed_orders]


def generate_feedback_event(order_id, customer_id, category, delivery_status):
    # 1. Late or Cancelled orders: 45% stay silent (Silent Dissatisfaction Gap)
    if delivery_status in ("DELIVERED_LATE", "CANCELLED"):
        if random.random() < 0.45:
            return None  # Silent churn risk

        channel = random.choice(["support_ticket", "csat_survey"])
        rating = random.choice([1, 2])
        template = random.choice(
            LATE_COMMENTS if delivery_status == "DELIVERED_LATE" else CANCELLED_COMMENTS
        )
        comment = template.format(category=category.lower())

    # 2. On-time orders: 20% SLA-vs-Sentiment mismatch, 50% positive, 30% silent happy
    else:
        roll = random.random()
        if roll < 0.20:
            # Operational SLA was "green", but product/packaging failed
            channel = random.choice(["support_ticket", "product_review"])
            rating = random.choice([1, 2])
            comment = random.choice(DAMAGED_MISMATCH_COMMENTS).format(
                category=category.lower()
            )
        elif roll < 0.70:
            channel = random.choice(["csat_survey", "product_review"])
            rating = random.choice([4, 5])
            comment = random.choice(POSITIVE_COMMENTS).format(category=category.lower())
        else:
            return None  # Quiet satisfied customer

    return {
        "feedback_id": f"FB-{uuid.uuid4().hex[:8].upper()}",
        "order_id": order_id,
        "customer_id": customer_id,
        "channel": channel,
        "rating": rating,
        "comment_text": comment,
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }


def main():
    print("Starting Voice of Customer (VoC) Producer (Ctrl+C to stop)...")
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = True
    producer = Producer(KAFKA_CONF)
    processed_orders = set()

    try:
        with conn.cursor() as cur:
            while True:
                new_rows = fetch_recent_completed_orders(cur, processed_orders)

                for order_id, customer_id, category, delivery_status in new_rows:
                    processed_orders.add(order_id)
                    event = generate_feedback_event(
                        order_id, customer_id, category, delivery_status
                    )

                    if event is None:
                        tag = "SILENT_RISK" if delivery_status != "DELIVERED_ON_TIME" else "SILENT_OK"
                        print(f"[{tag:<11}] {order_id} | {delivery_status}")
                        continue

                    producer.produce(
                        topic=TOPIC_NAME,
                        key=order_id.encode("utf-8"),
                        value=json.dumps(event).encode("utf-8"),
                        callback=delivery_report,
                    )
                    producer.poll(0)
                    print(
                        f"[FEEDBACK   ] {order_id} | {delivery_status:<17} | "
                        f"Rating: {event['rating']}* | {event['channel']}"
                    )

                producer.flush()
                time.sleep(3)
    except KeyboardInterrupt:
        print("\nStopping VoC Producer.")
    finally:
        producer.flush()
        conn.close()


if __name__ == "__main__":
    main()