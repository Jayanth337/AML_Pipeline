-- dbt/models/staging/stg_transactions.sql
-- Bronze Layer: Standardise raw PaySim transactions
-- 
-- This model does ONLY light cleaning:
--   - Cast types correctly
--   - Rename columns to standard naming convention
--   - Add audit columns
--   - NO business logic here

{{
    config(
        materialized = 'view',
        tags         = ['bronze', 'transactions']
    )
}}

with raw_transactions as (

    select * from {{ source('aml_raw', 'stg_paysim_transactions') }}

),

standardised as (

    select
        -- ── Identifiers ──────────────────────────────────────────────────────
        transaction_id,
        sender_id,
        receiver_id,

        -- ── Transaction attributes ────────────────────────────────────────
        upper(trim(transaction_type))   as transaction_type,
        cast(amount as numeric)         as amount_usd,
        upper(trim(currency))           as currency_code,
        upper(trim(channel))            as channel,

        -- ── Balance snapshots ─────────────────────────────────────────────
        cast(old_balance_orig as numeric) as sender_balance_before,
        cast(new_balance_orig as numeric) as sender_balance_after,
        cast(old_balance_dest as numeric) as receiver_balance_before,
        cast(new_balance_dest as numeric) as receiver_balance_after,

        -- ── Geography ─────────────────────────────────────────────────────
        upper(trim(country_origin))     as country_origin,
        upper(trim(country_dest))       as country_dest,

        -- ── Risk labels ───────────────────────────────────────────────────
        cast(is_fraud as integer)       as is_fraud,
        cast(is_flagged_fraud as integer) as is_rules_flagged,

        -- ── Derived flags (simple rules — to be beaten by ML layer) ──────
        case
            when cast(amount as numeric) >= 10000  then true
            else false
        end                                         as high_value_flag,

        case
            when upper(trim(country_origin)) != upper(trim(country_dest)) then true
            else false
        end                                         as cross_border_flag,

        case
            when transaction_type in ('TRANSFER', 'CASH_OUT') then true
            else false
        end                                         as high_risk_type_flag,

        -- ── Timestamps ────────────────────────────────────────────────────
        cast(transaction_ts as timestamp)   as transaction_ts,
        date(cast(transaction_ts as timestamp)) as transaction_date,
        extract(hour from cast(transaction_ts as timestamp)) as transaction_hour,
        cast(_loaded_at as timestamp)       as _loaded_at

    from raw_transactions

    -- Reject records with critical nulls
    where transaction_id is not null
      and amount is not null
      and cast(amount as numeric) > 0

)

select * from standardised
