SELECT
    *,
    filename AS source_file_path  -- Optional: captures the full S3 path of each row
FROM read_parquet(
    's3://raw-landing/kafka_orders/*/*.parquet',
    hive_partitioning = true,     -- Automatically parses year=2026/month=11/ into columns
    filename = true
)