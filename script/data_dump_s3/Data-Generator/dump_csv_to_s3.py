import sys
from pathlib import Path
import boto3

# Add 'script/' to sys.path so 'config' package can be imported from anywhere
sys.path.append(str(Path(__file__).resolve().parent.parent))
from config.config_loader import FILES_DIR, load_settings

def dump_csv_files_to_s3() -> None:
    cfg = load_settings()
    s3_cfg = cfg["s3"]
    bucket_name = s3_cfg["buckets"]["retail_raw"]

    s3_client = boto3.client(
        "s3",
        endpoint_url=s3_cfg["endpoint_url"],
        aws_access_key_id=s3_cfg["access_key"],
        aws_secret_access_key=s3_cfg["secret_key"],
        region_name=s3_cfg["region"],
    )

    csv_files = list(FILES_DIR.glob("*.csv"))
    if not csv_files:
        print(f"[WARN] No CSV files found in {FILES_DIR}")
        return

    for csv_path in csv_files:
        s3_key = f"csv_uploads/{csv_path.name}"
        s3_client.upload_file(str(csv_path), bucket_name, s3_key)
        print(f"[OK] Uploaded {csv_path.name} -> s3://{bucket_name}/{s3_key}")

if __name__ == "__main__":
    dump_csv_files_to_s3()