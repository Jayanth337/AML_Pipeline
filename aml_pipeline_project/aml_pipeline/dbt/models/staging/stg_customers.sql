-- dbt/models/staging/stg_customers.sql
-- Bronze Layer: Standardise customer data from SAS export

{{
    config(
        materialized = 'view',
        tags         = ['bronze', 'customers']
    )
}}

with raw_customers as (

    select * from {{ source('aml_raw', 'stg_sas_customer_export') }}

),

raw_risk_scores as (

    select * from {{ source('aml_raw', 'stg_sas_risk_scores') }}

),

joined as (

    select
        c.customer_id,
        upper(trim(c.country))          as country_code,
        upper(trim(c.risk_tier))        as risk_tier,
        cast(c.account_open_date as date) as account_open_date,
        cast(c.avg_monthly_volume as numeric) as avg_monthly_volume_usd,

        -- SAS risk model outputs
        cast(r.risk_score as numeric)   as sas_risk_score,
        cast(r.pep_flag as integer)     as pep_flag,
        cast(r.sanctions_flag as integer) as sanctions_flag,
        cast(r.adverse_media_flag as integer) as adverse_media_flag,
        upper(trim(r.kyc_status))       as kyc_status,
        cast(r.kyc_last_review_date as date) as kyc_last_review_date,
        cast(r.expected_monthly_volume as numeric) as expected_monthly_volume_usd,
        upper(trim(r.source_of_funds))  as source_of_funds,
        cast(r.enhanced_due_diligence as integer) as enhanced_due_diligence_flag,
        r.model_version                 as sas_model_version,
        cast(r.model_run_date as date)  as sas_model_run_date,

        -- Derived
        date_diff(current_date(), cast(c.account_open_date as date), day) as account_age_days,

        -- Audit
        cast(c._loaded_at as timestamp) as _loaded_at

    from raw_customers c
    left join raw_risk_scores r using (customer_id)

    where c.customer_id is not null

)

select * from joined
