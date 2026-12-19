{{
    config(
        materialized = 'incremental',
        unique_key = 'cart_id',
        incremental_strategy = 'merge',
        on_schema_change = 'append_new_columns'
    )
}}

with src as (
    select 
    cart_id
    ,total
    ,discountedTotal
    ,user_id
    ,totalProducts
    ,totalQuantity
    ,updated_at
    ,_ingested_at
    ,'{{ invocation_id }}' as _invocation_id
    ,is_deleted

    from {{ source('raw','orders') }}

    {% if is_incremental()%}
        where _ingested_at > (select max(_ingested_at) from {{ this }} )
    {% endif %}
) 

select cart_id
    ,total
    ,discountedTotal
    ,user_id
    ,totalProducts
    ,totalQuantity
    ,updated_at
    ,_ingested_at
    ,_invocation_id
    ,is_deleted
    from src
    {{ qualify_on_grain(['cart_id']) }}
