select _ingested_at,* from silver.raw_users where _ingested_at >
(select min(_ingested_at) from silver.raw_users)
