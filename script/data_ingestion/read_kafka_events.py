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
s3_config=cfg["s3"]

# configure seaweedfs S3 client
s3_client = boto3.client(
    "s3",
    endpoint_url=s3_config["endpoint_url"],
    aws_access_key_id=s3_config["access_key"],
    aws_secret_access_key=s3_config["secret_key"],
    region_name=s3_config["region"],
)
bucket_name = s3_config["buckets"]["raw_landing"]

print(bucket_name)