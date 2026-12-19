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
    ,is_deleted

    from {{ source('raw','products') }}

    {% if is_incremental() %}
        where _ingested_at > (select max(_ingested_at) from {{this}}) 
    {% endif %}
)

select id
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
    ,_invocation_id
    ,is_deleted from src
{{ qualify_on_grain(['id']) }}