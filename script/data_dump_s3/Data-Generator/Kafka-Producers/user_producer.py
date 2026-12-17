import sys
import uuid
import json
import random
from confluent_kafka import Producer
from pathlib import Path
import pandas as pd

sys.path.append(str(Path(__file__).resolve().parent.parent.parent.parent))
from config.config_loader import FILES_DIR, load_settings


CONFIG_DIR = Path(__file__).resolve().parent           # ~/project-callisto/script/config
SCRIPT_DIR = CONFIG_DIR.parent.parent.parent                         # ~/project-callisto/script
PROJECT_ROOT = SCRIPT_DIR.parent                      
FILES_DIR = PROJECT_ROOT / "files" 

cfg = load_settings()
kafka_cfg = cfg["kafka"]
kafka_bootstrap_servers = kafka_cfg["bootstrap_servers"]
kafka_topic = kafka_cfg["topic_orders"]
producer_config ={
    "bootstrap.servers": kafka_bootstrap_servers,
    "broker.address.family": "v4",  # Forces IPv4 on macOS to prevent [::1]:9092 errors
    }
producer = Producer(producer_config)

df = pd.read_csv(f"{FILES_DIR}/users.csv")


def update_random_record(df: pd.DataFrame) -> dict:
    
    sample_df = df.sample(n=1)

    payload = sample_df.where(pd.notnull(sample_df), None).to_dict(orient="records")[0]
    update_list = ["bank_cardType", "crypto_coin", "company_department"]
    for i in update_list:
        payload[i] = random.choice(df[i].unique())

    return payload

def insert_new_record(df: pd.DataFrame) -> dict:
    
    sample_df = df.sample(n=1)
    new_id = df.user_id.max() + 1
    sample_df.user_id = new_id
    update_list = ["firstName", "lastName", "age", "bloodGroup", "role", "hair_color", "hair_type", "company_name", "company_department", "company_address_city", "bank_cardType"]
    for i in update_list:
        sample_df[i] = random.choice(df[i].unique())
    sample_df.email = sample_df.firstName + sample_df.lastName + '@dummyjson.com'
    
    payload = sample_df.where(pd.notnull(sample_df), None).to_dict(orient="records")[0]
    insert_to_csv(sample_df)
    return payload
    
def insert_to_csv(row)-> None:
    print("New row generated:", row.to_dict(orient="records")[0])
    # Ensure trailing newline before appending when enabling:
    # csv_path = Path(FILES_DIR) / "users.csv"
    row.to_csv(f"{FILES_DIR}/users.csv", index=False, mode="a", header=False)

def get_payload() -> dict:
    df = pd.read_csv(Path(FILES_DIR) / "users.csv")
    action = random.choices(["Update", "Insert"], weights=[65, 35], k=1)[0]
    if action == "Update":
        return update_random_record(df)
    return insert_new_record(df)

def delivery_report(err, msg):
    """Callback triggered once Kafka acknowledges the message."""
    if err is not None:
        print(f"[❌ ERROR] Message delivery failed: {err}")
    else:
        print(
            f"[✅ OK] Delivered to topic '{msg.topic()}' "
            f"[partition {msg.partition()}] at offset {msg.offset()}"
            f" with key '{msg.key().decode('utf-8')}'"
        )

if __name__ == "__main__":
    payload = get_payload()
    payload_bytes = json.dumps(payload).encode("utf-8")
    key_bytes = str(payload["user_id"]).encode("utf-8")

    producer.produce(
        topic=kafka_topic,
        key=key_bytes,
        value=payload_bytes,
        callback=delivery_report,
    )

    remaining = producer.flush(timeout=10)
    if remaining > 0:
        print(f"[WARN] {remaining} message(s) were not delivered before timeout!")




