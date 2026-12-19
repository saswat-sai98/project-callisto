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

    from {{ source('raw','orders') }}

    {% if is_incremental()%}
        where _ingested_at > (select max(_ingested_at) from {{ this }} ) and is_deleted = False
    {% else %}
        where is_deleted = False
    {% endif %}
) 

select * from src
qualify row_number() over (partition by cart_id order by updated_at desc) =1
