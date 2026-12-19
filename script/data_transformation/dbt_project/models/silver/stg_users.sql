{{
    config(
        materialized = 'incremental',
        unique_key = 'user_id',
        incremental_strategy = 'merge',
        on_schema_change = 'append_new_columns'
    )
}}


with src as (
    select 
    user_id
    ,firstName
    ,lastName
    ,maidenName
    ,age
    ,gender
    ,email
    ,phone
    ,username
    ,birthDate
    ,image
    ,bloodGroup
    ,height
    ,weight
    ,eyeColor
    ,ip
    ,macAddress
    ,university
    ,userAgent
    ,role
    ,hair_color
    ,hair_type
    ,address_address
    ,address_city
    ,address_state
    ,address_stateCode
    ,address_postalCode
    ,address_coordinates_lat
    ,address_coordinates_lng
    ,address_country
    ,bank_cardExpire
    ,bank_cardNumber
    ,bank_cardType
    ,bank_currency
    ,bank_iban
    ,company_department
    ,company_name
    ,company_title
    ,company_address_address
    ,company_address_city
    ,company_address_state
    ,company_address_stateCode
    ,company_address_postalCode
    ,company_address_coordinates_lat
    ,company_address_coordinates_lng
    ,company_address_country
    ,crypto_coin
    ,crypto_network
    ,updated_at
    ,_ingested_at
    ,'{{ invocation_id }}' as _invocation_id
    ,is_deleted

    from {{ source('raw','users') }} 

    {% if is_incremental() %}
        where _ingested_at > (select max(_ingested_at) from {{ this }} ) 
    {% endif %}

)

select user_id
    ,firstName
    ,lastName
    ,maidenName
    ,age
    ,gender
    ,email
    ,phone
    ,username
    ,birthDate
    ,image
    ,bloodGroup
    ,height
    ,weight
    ,eyeColor
    ,ip
    ,macAddress
    ,university
    ,userAgent
    ,role
    ,hair_color
    ,hair_type
    ,address_address
    ,address_city
    ,address_state
    ,address_stateCode
    ,address_postalCode
    ,address_coordinates_lat
    ,address_coordinates_lng
    ,address_country
    ,bank_cardExpire
    ,bank_cardNumber
    ,bank_cardType
    ,bank_currency
    ,bank_iban
    ,company_department
    ,company_name
    ,company_title
    ,company_address_address
    ,company_address_city
    ,company_address_state
    ,company_address_stateCode
    ,company_address_postalCode
    ,company_address_coordinates_lat
    ,company_address_coordinates_lng
    ,company_address_country
    ,crypto_coin
    ,crypto_network
    ,updated_at
    ,_ingested_at
    , _invocation_id
    ,is_deleted from src
{{ qualify_on_grain(['user_id']) }}