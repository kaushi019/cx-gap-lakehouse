import random
import time
import uuid
from datetime import datetime, timedelta
import psycopg2
import os
from dotenv import load_dotenv

load_dotenv()

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB"),
    "user": os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
}

CATEGORIES = {
    "Laptops": (650.0, 2200.0),
    "Mobiles": (250.0, 1200.0),
    "TVs": (400.0, 1800.0),
    "Appliances": (180.0, 1400.0),
    "Audio": (60.0, 450.0),
}

WAREHOUSES = ["WH-NORTH-01", "WH-WEST-01", "WH-SOUTH-02"]
CARRIERS = ["MetroLogistics", "PrimeFreight", "SwiftCargo"]


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def create_new_order(cur):
    order_id = f"ORD-{uuid.uuid4().hex[:8].upper()}"
    customer_id = f"CUST-{random.randint(1000, 9999)}"
    category = random.choice(list(CATEGORIES.keys()))
    low, high = CATEGORIES[category]
    order_value = round(random.uniform(low, high), 2)

    cur.execute(
        """
        INSERT INTO orders (order_id, customer_id, product_category, order_value, order_status)
        VALUES (%s, %s, %s, %s, 'PLACED')
        """,
        (order_id, customer_id, category, order_value),
    )
    print(f"[PLACED]    {order_id} | {category:<10} | ${order_value:>7.2f}")
    return order_id


def ship_placed_orders(cur):
    cur.execute(
        """
        SELECT order_id FROM orders
        WHERE order_status = 'PLACED'
        ORDER BY created_at ASC
        LIMIT 2
        """
    )
    rows = cur.fetchall()

    for (order_id,) in rows:
        shipment_id = f"SHP-{uuid.uuid4().hex[:8].upper()}"
        warehouse = random.choice(WAREHOUSES)
        # Bias SwiftCargo toward WH-SOUTH-02 to create a clear root-cause hotspot
        carrier = "SwiftCargo" if (warehouse == "WH-SOUTH-02" and random.random() < 0.6) else random.choice(CARRIERS)
        promised_ts = datetime.now() + timedelta(days=random.randint(2, 5))

        cur.execute(
            """
            INSERT INTO shipments (
                shipment_id, order_id, warehouse_id, carrier,
                promised_delivery_ts, delivery_status
            )
            VALUES (%s, %s, %s, %s, %s, 'IN_TRANSIT')
            """,
            (shipment_id, order_id, warehouse, carrier, promised_ts),
        )
        cur.execute(
            """
            UPDATE orders
            SET order_status = 'SHIPPED', updated_at = NOW()
            WHERE order_id = %s
            """,
            (order_id,),
        )
        print(f"[SHIPPED]   {order_id} | {warehouse} | {carrier}")


def complete_shipped_orders(cur):
    cur.execute(
        """
        SELECT s.shipment_id, s.order_id, s.warehouse_id, s.carrier, s.promised_delivery_ts
        FROM shipments s
        JOIN orders o ON s.order_id = o.order_id
        WHERE s.delivery_status = 'IN_TRANSIT'
        ORDER BY s.updated_at ASC
        LIMIT 2
        """
    )
    rows = cur.fetchall()

    for shipment_id, order_id, warehouse, carrier, promised_ts in rows:
        # 8% chance of post-shipment cancellation (major CX failure)
        if random.random() < 0.08:
            cur.execute(
                """
                UPDATE shipments
                SET delivery_status = 'CANCELLED', updated_at = NOW()
                WHERE shipment_id = %s
                """,
                (shipment_id,),
            )
            cur.execute(
                """
                UPDATE orders
                SET order_status = 'CANCELLED', updated_at = NOW()
                WHERE order_id = %s
                """,
                (order_id,),
            )
            print(f"[CANCELLED] {order_id} | {warehouse} | {carrier}")
            continue

        # Inject intentional operational delay hotspot on WH-SOUTH-02 / SwiftCargo
        delay_prob = 0.45 if (warehouse == "WH-SOUTH-02" or carrier == "SwiftCargo") else 0.10
        is_late = random.random() < delay_prob

        if is_late:
            delay_days = random.randint(2, 5)
            actual_ts = promised_ts + timedelta(days=delay_days)
            delivery_status = "DELIVERED_LATE"
        else:
            actual_ts = promised_ts - timedelta(hours=random.randint(1, 18))
            delivery_status = "DELIVERED_ON_TIME"

        cur.execute(
            """
            UPDATE shipments
            SET actual_delivery_ts = %s, delivery_status = %s, updated_at = NOW()
            WHERE shipment_id = %s
            """,
            (actual_ts, delivery_status, shipment_id),
        )
        cur.execute(
            """
            UPDATE orders
            SET order_status = 'DELIVERED', updated_at = NOW()
            WHERE order_id = %s
            """,
            (order_id,),
        )
        print(f"[{delivery_status:<17}] {order_id} | {warehouse} | {carrier}")


def main():
    print("Starting Retail Ops Simulator (Ctrl+C to stop)...")
    conn = get_connection()
    conn.autocommit = True

    try:
        with conn.cursor() as cur:
            while True:
                create_new_order(cur)
                ship_placed_orders(cur)
                complete_shipped_orders(cur)
                time.sleep(2)
    except KeyboardInterrupt:
        print("\nStopping Retail Ops Simulator.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()