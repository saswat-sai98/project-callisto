{{
    config(
        materialized = 'incremental',
        unique_key = 'category_id',
        incremental_strategy = 'merge',
        on_schema_change = 'append_new_columns'
    )
}}

with src as (
    select 
    category_id
    ,slug
    ,name
    ,url
    ,updated_at
    ,_ingested_at
    ,'{{invocation_id}}' as _invocation_id
    ,is_deleted

    from {{ source('raw','product_categories')}}

    {% if is_incremental() %}
        where _ingested_at > (select max(_ingested_at) from {{this}}) 
    {% endif %}
)

select category_id
    ,slug
    ,name
    ,url
    ,updated_at
    ,_ingested_at
    ,_invocation_id
    ,is_deleted from src
{{ qualify_on_grain(['category_id']) }}