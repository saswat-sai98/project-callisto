from confluent_kafka import Consumer, KafkaError
from pathlib import Path
import sys 
import json
import io
import uuid 
from datetime import datetime, timezone
from typing import Dict, Any, List 
import boto3
import pyarrow as pa
import pyarrow.parquet as pq


sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import FILES_DIR, load_settings



cfg = load_settings()
kafka_cfg = cfg["kafka"] 
s3_config = cfg["s3"]
kafka_bootstrap_servers = kafka_cfg["bootstrap_servers"]

# configure Kafka consumer
consumer_config = {
    "bootstrap.servers": kafka_bootstrap_servers,
    "group.id": "order_group",
    "auto.offset.reset": "earliest",
    "broker.address.family": "v4",  # Forces IPv4 on macOS to prevent [::1]:9092 errors
    "enable.auto.commit": False,
}

consumer = Consumer(consumer_config)
topic_name = kafka_cfg["topic_orders"]
consumer.subscribe([topic_name])

# configure seaweedfs S3 client
s3_client = boto3.client(
    "s3",
    endpoint_url=s3_config["endpoint_url"],
    aws_access_key_id=s3_config["access_key"],
    aws_secret_access_key=s3_config["secret_key"],
    region_name=s3_config["region"],
)
bucket_name = s3_config["buckets"]["raw_landing"]

# micro batch flush to s3 fuction (buffer to parquet and flush to s3)
def flush_batch_to_seaweedfs(records: List[Dict[str, Any]]) -> None:
    if not records :
        return
    now = datetime.now(timezone.utc)
    partition_date = now.strftime("%Y-%m-%d")
    batch_id = now.strftime("%H%M%S") + "_" + str(uuid.uuid4().hex[:6])

    # add ingestion metadata to each record
    for record in records:
        record["_kafka_ingest_at"] = now.isoformat()

    # Convert list of dicts -> PyArrow Table -> In-Memory Parquet Buffer
    table = pa.Table.from_pylist(records)
    parquet_buffer = io.BytesIO()
    pq.write_table(table, parquet_buffer, compression="snappy")
    parquet_buffer.seek(0)

    # S3 Key: s3://raw-landing/kafka_orders/dt=2026-11-15/batch_173800_a1b2c3.parquet
    s3_key = f"kafka_orders/dt={partition_date}/batch_{batch_id}.parquet"

    s3_client.put_object(
        Bucket=bucket_name,
        Key=s3_key,
        Body=parquet_buffer.getvalue(),
    )
    print(f"[S3 FLUSH] Wrote {len(records)} Kafka events -> s3://{bucket_name}/{s3_key}")


# main polling loop to consume messages from Kafka
def run_consumer(batch_size: int = 10, poll_timeout_sec: float = 5.0) -> None:


    print(f"👂[INFO] Listening to Kafka topic '{topic_name}'...(Press Ctrl+C to stop)")
    batch_buffer: List[Dict[str, Any]] = []

    try:


        while True:
            msg = consumer.poll(timeout=poll_timeout_sec)  # Wait for a message for up to 1 second
        
            if msg is None:
                if batch_buffer:
                    flush_batch_to_seaweedfs(batch_buffer)
                    consumer.commit(asynchronous=False)
                    batch_buffer.clear()
                continue  # No message received, continue polling
        
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f"[⚠️ INFO] Reached end of partition {msg.partition()} at offset {msg.offset()}")
                else:
                    print(f"[❌ ERROR] Kafka error: {msg.error()}")
                continue
        
            value = msg.value().decode("utf-8")
            order = json.loads(value)
            order["_kafka_partition"] = msg.partition()
            order["_kafka_offset"] = msg.offset()
            batch_buffer.append(order)
            
            print(f"[CONSUMED] Offset {msg.offset()} | Order: {order.get('order_id')}")

            # Once buffer hits batch_size, write to SeaweedFS and commit Kafka offsets
            if len(batch_buffer) >= batch_size:
                flush_batch_to_seaweedfs(batch_buffer)
                consumer.commit(asynchronous=False)
                batch_buffer.clear()

            print(f"📦 Received Order: {order['quantity']} X {order['item']} for USD: {order['price']} from User: {order['name']}")


    except KeyboardInterrupt:
        print("\n[STOPPING] Flushing remaining buffered messages before exit...")
        if batch_buffer:
            flush_batch_to_seaweedfs(batch_buffer)
            consumer.commit(asynchronous=False)
    finally:
        consumer.close()
        print("[CLOSED] Kafka consumer shut down cleanly.")

    
if __name__ == "__main__":
    run_consumer(batch_size=20, poll_timeout_sec=5.0)

