{{
    config(
        materialized = 'incremental',
        unique_key = ['cart_item_id','cart_id','user_id','product_id'],
        incremental_strategy = 'delete+insert'
    )
}}

{% if is_incremental() %}
    {% set watermark_query %}
        SELECT
            -- Cast to VARCHAR so it matches the 'YYYY-MM-DD' format of the dt partition folder
            COALESCE(MAX(dt)::VARCHAR, '1900-01-01') AS max_dt,
            -- Filter specifically for the kafka_/users/ path so the CSV path doesn't block it
            COALESCE(
                MAX(CASE WHEN _source_file LIKE '%/kafka_/order_items/%' THEN _source_file END),
                ''
            ) AS max_file
        FROM {{ this }}
    {% endset %}

    {% set results = run_query(watermark_query) %}
    {% if execute %}
        {% set max_dt = results.columns[0][0] %}
        {% set max_file = results.columns[1][0] %}
    {% else %}
        {% set max_dt = '1900-01-01' %}
        {% set max_file = '' %}
    {% endif %}
{% endif %}

{% if not is_incremental() %}

    -- Initial load from historical CSV backup
    SELECT
        *, 0 as Is_Deleted, CURRENT_TIMESTAMP AS src_ingested_at,
        CURRENT_DATE::VARCHAR AS dt,
        's3://retail-raw/csv_uploads/order_items.csv' AS _source_file,
        CURRENT_TIMESTAMP AS _ingested_at
    FROM read_csv_auto('s3://retail-raw/csv_uploads/order_items.csv')

{% else %}

    -- Incremental load from Kafka Parquet batches
    SELECT
        * EXCLUDE (filename, dt),
        dt::VARCHAR AS dt,
        filename AS _source_file,
        CURRENT_TIMESTAMP AS _ingested_at
    FROM read_parquet(
        's3://retail-raw/kafka_/order_items/dt=*/batch_*.parquet',
        hive_partitioning = true,
        filename = true,
        union_by_name = true
    )
    WHERE
        dt::VARCHAR >= '{{ max_dt }}'
        AND filename > '{{ max_file }}'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY user_id
        ORDER BY updated_at DESC
    ) = 1

{% endif %}