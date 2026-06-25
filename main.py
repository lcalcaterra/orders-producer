from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import (
    SerializationContext, MessageField, StringSerializer
)
import json

# 1. Carica lo schema dal file
with open("schemas/order.avsc") as f:
    schema_str = f.read()

# 2. Configura il client dello Schema Registry
sr_client = SchemaRegistryClient({"url": "http://localhost:8081"})

# 3. Crea il serializzatore Avro
avro_serializer = AvroSerializer(
    schema_registry_client=sr_client,
    schema_str=schema_str,
    to_dict=lambda obj, ctx: obj,  # il messaggio è già un dict
)

string_serializer = StringSerializer("utf_8")

# 4. Crea il producer
producer = Producer({"bootstrap.servers": "localhost:42215"})

# 5. Produci un messaggio
order = {
    "order_id": "abc-123",
    "customer_id": "C001",
    "customer_name": "Mario Rossi",
    "total_amount": 149.99,
    "currency": "EUR",
    "status": "confirmed",
    "payment_method": "credit_card",
    "created_at": "2026-06-25T13:00:00+00:00",
}

producer.produce(
    topic="orders",
    key=string_serializer(order["order_id"]),
    value=avro_serializer(
        order,
        SerializationContext("orders", MessageField.VALUE)
    ),
)
producer.flush()