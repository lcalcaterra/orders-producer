from confluent_kafka import Producer
import json
import random
import time
from datetime import datetime, timezone
import uuid

PRODUCTS = [
    {"id": "P001", "name": "Laptop Pro 15", "category": "Electronics", "unit_price": 1299.99},
    {"id": "P002", "name": "Wireless Mouse", "category": "Electronics", "unit_price": 29.99},
    {"id": "P003", "name": "USB-C Hub", "category": "Electronics", "unit_price": 49.99},
    {"id": "P004", "name": "Mechanical Keyboard", "category": "Electronics", "unit_price": 119.99},
    {"id": "P005", "name": "Running Shoes", "category": "Sport", "unit_price": 89.99},
    {"id": "P006", "name": "Coffee Beans 1kg", "category": "Food", "unit_price": 18.50},
    {"id": "P007", "name": "Python Book", "category": "Books", "unit_price": 39.99},
    {"id": "P008", "name": "Desk Lamp", "category": "Home", "unit_price": 34.99},
]

CUSTOMERS = [
    {"id": "C001", "name": "Mario Rossi",     "email": "mario.rossi@example.it",    "city": "Roma"},
    {"id": "C002", "name": "Giulia Bianchi",  "email": "giulia.b@example.it",       "city": "Milano"},
    {"id": "C003", "name": "Luca Ferrari",    "email": "luca.ferrari@example.it",   "city": "Napoli"},
    {"id": "C004", "name": "Sara Conti",      "email": "sara.conti@example.it",     "city": "Lanciano"},
    {"id": "C005", "name": "Marco Esposito",  "email": "m.esposito@example.it",     "city": "Torino"},
]

STATUSES = ["pending", "confirmed", "processing", "shipped"]


def build_order():
    customer = random.choice(CUSTOMERS)
    items = random.sample(PRODUCTS, k=random.randint(1, 3))
    order_items = []
    total = 0.0
    for product in items:
        qty = random.randint(1, 4)
        subtotal = round(product["unit_price"] * qty, 2)
        total += subtotal
        order_items.append({
            "product_id": product["id"],
            "product_name": product["name"],
            "category": product["category"],
            "unit_price": product["unit_price"],
            "quantity": qty,
            "subtotal": subtotal,
        })

    return {
        "order_id": str(uuid.uuid4()),
        "customer": customer,
        "items": order_items,
        "total_amount": round(total, 2),
        "currency": "EUR",
        "status": random.choice(STATUSES),
        "payment_method": random.choice(["credit_card", "paypal", "bank_transfer"]),
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


def delivery_report(err, msg):
    if err:
        print(f"[ERROR] Delivery failed: {err}")
    else:
        order = json.loads(msg.value().decode("utf-8"))
        print(
            f"[OK] order_id={order['order_id'][:8]}...  "
            f"customer={order['customer']['name']:<20}  "
            f"total=€{order['total_amount']:>8.2f}  "
            f"status={order['status']:<12}  "
            f"partition={msg.partition()} offset={msg.offset()}"
        )


def main():
    producer = Producer({
        "bootstrap.servers": "localhost:42215",
        "client.id": "order-producer",
    })

    TOPIC = "orders"
    N_MESSAGES = 10       # numero di ordini da produrre
    DELAY_SECONDS = 0.5   # pausa tra un messaggio e l'altro

    print(f"Producing {N_MESSAGES} orders to topic '{TOPIC}'...\n")

    for i in range(N_MESSAGES):
        order = build_order()
        producer.produce(
            topic=TOPIC,
            key=order["order_id"],
            value=json.dumps(order, ensure_ascii=False),
            callback=delivery_report,
        )
        producer.poll(0)
        time.sleep(DELAY_SECONDS)

    producer.flush()
    print("\nDone.")


if __name__ == "__main__":
    main()