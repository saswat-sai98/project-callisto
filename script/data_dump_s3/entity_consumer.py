import io
import json
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pandas as pd
from botocore.client import Config
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import load_settings

BATCH_SIZE = 10            # Flush a topic when it reaches this many messages
FLUSH_INTERVAL_SEC = 10.0  # Or flush every N seconds even if batch isn't full


_last_batch_ts = 0


def ensure_topics(bootstrap_servers: str, topics: list[str]) -> None:
    admin = AdminClient({
        "bootstrap.servers": bootstrap_servers,
        "broker.address.family": "v4",
    })
    existing = set(admin.list_topics(timeout=5).topics.keys())
    missing = [t for t in topics if t not in existing]
    if not missing:
        return
    futures = admin.create_topics([
        NewTopic(topic, num_partitions=1, replication_factor=1) for topic in missing
    ])
    for topic, fut in futures.items():
        try:
            fut.result()
            print(f"[INFO] Created Kafka topic '{topic}'")
        except Exception as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise


def get_s3_client(s3_cfg: dict):
    endpoint = s3_cfg["endpoint_url"]
    if not endpoint.startswith("http"):
        scheme = "https" if s3_cfg.get("use_ssl", False) else "http"
        endpoint = f"{scheme}://{endpoint}"

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=s3_cfg["access_key"],
        aws_secret_access_key=s3_cfg["secret_key"],
        region_name=s3_cfg.get("region", "us-east-1"),
        use_ssl=s3_cfg.get("use_ssl", False),
        config=Config(s3={"addressing_style": s3_cfg.get("url_style", "path")}),
    )


def flush_buffers_to_s3(s3_client, bucket: str, buffers: dict[str, list[dict]]) -> int:
    global _last_batch_ts
    now = datetime.now(timezone.utc)
    dt_str = now.strftime("%Y-%m-%d")
    batch_ts = max(int(now.timestamp() * 1000), _last_batch_ts + 1)
    _last_batch_ts = batch_ts

    flushed_count = 0
    for topic, records in list(buffers.items()):
        if not records:
            continue

        df = pd.DataFrame(records)
        parquet_buffer = io.BytesIO()
        df.to_parquet(parquet_buffer, index=False, engine="pyarrow")
        parquet_buffer.seek(0)

        s3_key = f"kafka_/{topic}/dt={dt_str}/batch_{batch_ts}.parquet"
        s3_client.put_object(
            Bucket=bucket,
            Key=s3_key,
            Body=parquet_buffer.getvalue(),
            ContentType="application/octet-stream",
        )
        print(f"[OK] Flushed {len(records)} rows -> s3://{bucket}/{s3_key}")
        flushed_count += len(records)
        buffers[topic].clear()

    return flushed_count


def run_consumer() -> None:
    cfg = load_settings()
    s3_cfg = cfg["s3"]
    kafka_cfg = cfg["kafka"]

    target_bucket = s3_cfg["buckets"]["retail_raw"]
    s3_client = get_s3_client(s3_cfg)

    topics = [
        kafka_cfg["topic_users"],
        kafka_cfg["topic_products"],
        kafka_cfg["topic_product_categories"],
        kafka_cfg["topic_orders"],
        kafka_cfg["topic_order_items"],
        kafka_cfg["topic_product_reviews"],
    ]
    ensure_topics(kafka_cfg["bootstrap_servers"], topics)

    consumer = Consumer({
        "bootstrap.servers": kafka_cfg["bootstrap_servers"],
        "group.id": "callisto-s3-parquet-sink",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # Commit offsets only after S3 upload succeeds
        "broker.address.family": "v4",
    })
    consumer.subscribe(topics)
    print(f"[INFO] Consumer listening on topics: {topics}")
    print(f"[INFO] Writing Parquet batches to s3://{target_bucket}/kafka_/<topic>/dt=YYYY-MM-DD/")

    buffers: dict[str, list[dict]] = defaultdict(list)
    last_flush = time.time()

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is not None:
                if msg.error():
                    if msg.error().code() in (
                        KafkaError._PARTITION_EOF,
                        KafkaError.UNKNOWN_TOPIC_OR_PART,
                    ):
                        continue
                    print(f"[ERROR] Kafka error: {msg.error()}")
                    continue

                topic = msg.topic()
                payload = json.loads(msg.value().decode("utf-8"))
                payload["_kafka_partition"] = msg.partition()
                payload["_kafka_offset"] = msg.offset()
                buffers[topic].append(payload)

                if len(buffers[topic]) >= BATCH_SIZE:
                    if flush_buffers_to_s3(s3_client, target_bucket, buffers) > 0:
                        consumer.commit(asynchronous=False)
                    last_flush = time.time()

            if (time.time() - last_flush) >= FLUSH_INTERVAL_SEC:
                if any(buffers.values()):
                    if flush_buffers_to_s3(s3_client, target_bucket, buffers) > 0:
                        consumer.commit(asynchronous=False)
                last_flush = time.time()

    except KeyboardInterrupt:
        print("\n[INFO] Shutting down consumer, flushing remaining buffers...")
    finally:
        try:
            if any(buffers.values()):
                if flush_buffers_to_s3(s3_client, target_bucket, buffers) > 0:
                    consumer.commit(asynchronous=False)
        except Exception as exc:
            print(f"[ERROR] Failed to flush/commit on shutdown: {exc}")
        finally:
            consumer.close()
            print("[OK] Consumer closed cleanly.")


if __name__ == "__main__":
    run_consumer()