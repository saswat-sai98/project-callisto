import sys
import uuid
import json
import random
from confluent_kafka import Producer
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import FILES_DIR, load_settings

cfg = load_settings()
kafka_cfg = cfg["kafka"]
kafka_bootstrap_servers = kafka_cfg["bootstrap_servers"]
kafka_topic = kafka_cfg["topic_orders"]
producer_config ={
    "bootstrap.servers": kafka_bootstrap_servers,
    "broker.address.family": "v4",  # Forces IPv4 on macOS to prevent [::1]:9092 errors
    }
producer = Producer(producer_config)

def delivery_report(err, msg):
    """Callback triggered once Kafka acknowledges the message."""
    if err is not None:
        print(f"[❌ ERROR] Message delivery failed: {err}")
    else:
        print(
            f"[✅ OK] Delivered to topic '{msg.topic()}' "
            f"[partition {msg.partition()}] at offset {msg.offset()}"
            f" with key '{msg.key().decode('utf-8')}'"
            f" and value '{msg.value().decode('utf-8')}'"
        )
def get_order_payload() -> dict:
    """Generates a sample order payload."""
    names = ["Sai", "Alex", "Jordan", "Taylor", "Morgan"]
    items = ["Laptop", "Smartphone", "Headphones", "Monitor", "Keyboard"] 

    return {
        "order_id": str(uuid.uuid4()),
        "customer_id": str(uuid.uuid4()),
        "name": random.choice(names),
        "item": random.choice(items),
        "quantity": random.randint(1, 10),
        "price": round(random.uniform(500.00, 2000.00), 2)
    }



payload_bytes=json.dumps(get_order_payload()).encode('utf-8');
producer.produce(topic=kafka_topic,
                 key=get_order_payload()["order_id"],
                 value=payload_bytes,
                 callback=delivery_report)

remaining = producer.flush(timeout=10)
if remaining > 0:
    print(f"[WARN] {remaining} message(s) were not delivered before timeout!")
