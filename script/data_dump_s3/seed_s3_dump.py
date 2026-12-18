import io
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pandas as pd
from botocore.client import Config

sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import FILES_DIR, load_settings

ENTITIES = [
    "users",
    "products",
    "product_categories",
    "orders",
    "order_items",
    "product_reviews",
]


def get_s3_client(s3_cfg: dict):
    endpoint = s3_cfg["endpoint_url"]
    if not endpoint.startswith("http"):
        endpoint = f"http://{endpoint}"

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=s3_cfg["access_key"],
        aws_secret_access_key=s3_cfg["secret_key"],
        region_name=s3_cfg.get("region", "us-east-1"),
        config=Config(s3={"addressing_style": "path"}),  # Required for SeaweedFS
    )


def seed_source_csvs() -> None:
    cfg = load_settings()
    s3_cfg = cfg["s3"]
    bucket = s3_cfg["buckets"]["ssot"]
    s3 = get_s3_client(s3_cfg)

    now_iso = datetime.now(timezone.utc).isoformat()

    for entity in ENTITIES:
        local_path = Path(FILES_DIR) / f"{entity}.csv"
        if not local_path.exists():
            print(f"[SKIP] {local_path} not found.")
            continue

        df = pd.read_csv(local_path)

        # Add SSOT CDC metadata columns if missing
        if "is_deleted" not in df.columns:
            df["is_deleted"] = False
        if "_op" not in df.columns:
            df["_op"] = "INITIAL"
        if "updated_at" not in df.columns:
            df["updated_at"] = now_iso

        buffer = io.StringIO()
        df.to_csv(buffer, index=False)

        s3_key = f"source_csv/{entity}.csv"
        s3.put_object(
            Bucket=bucket,
            Key=s3_key,
            Body=buffer.getvalue().encode("utf-8"),
            ContentType="text/csv",
        )
        print(f"[OK] Uploaded {len(df)} rows -> s3://{bucket}/{s3_key}")


if __name__ == "__main__":
    seed_source_csvs()