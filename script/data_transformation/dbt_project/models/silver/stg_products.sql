{{
    config(
        materialized = 'incremental',
        unique_key = ['id'],
        incremental_strategy = 'merge',
        on_schema_change = 'append_new_columns'
    )
}}

with src as (
    select 
    id
    ,title
    ,description
    ,category
    ,price
    ,discountPercentage
    ,rating
    ,stock
    ,tags
    ,brand
    ,sku
    ,weight
    ,warrantyInformation
    ,shippingInformation
    ,availabilityStatus
    ,returnPolicy
    ,minimumOrderQuantity
    ,images
    ,thumbnail
    ,dimensions_width
    ,dimensions_height
    ,dimensions_depth
    ,meta_createdAt
    ,meta_updatedAt
    ,meta_barcode
    ,meta_qrCode
    ,updated_at
    ,_ingested_at
    ,'{{ invocation_id }}' as _invocation_id

    from {{ source('raw','products') }}

    {% if is_incremental() %}
        where _ingested_at > (select max(_ingested_at) from {{this}}) and is_deleted = False
    {% else %}
        where is_deleted = False
    {% endif %}
)

select * from src
qualify row_number() over (partition by id order by updated_at desc) = 1