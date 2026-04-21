-- dbt/models/intermediate/fct_transactions.sql
-- Silver Layer: Enriched transaction fact table
--
-- Joins transaction data with customer risk profiles.
-- This is the core analytical table used by all Gold models.

{{
    config(
        materialized    = 'table',
        partition_by    = {
            'field':     'transaction_date',
            'data_type': 'date'
        },
        cluster_by      = ['transaction_type', 'country_origin'],
        tags            = ['silver', 'transactions', 'core']
    )
}}

with transactions as (

    select * from {{ ref('stg_transactions') }}

),

sender_profile as (

    select * from {{ ref('stg_customers') }}

),

receiver_profile as (

    select * from {{ ref('stg_customers') }}

),

enriched as (

    select
        -- ── Core transaction fields ────────────────────────────────────────
        t.transaction_id,
        t.transaction_type,
        t.amount_usd,
        t.currency_code,
        t.channel,
        t.transaction_date,
        t.transaction_ts,
        t.transaction_hour,

        -- ── Sender attributes ─────────────────────────────────────────────
        t.sender_id,
        t.country_origin,
        t.sender_balance_before,
        t.sender_balance_after,
        s.risk_tier                         as sender_risk_tier,
        s.sas_risk_score                    as sender_risk_score,
        s.pep_flag                          as sender_pep_flag,
        s.sanctions_flag                    as sender_sanctions_flag,
        s.kyc_status                        as sender_kyc_status,
        s.account_age_days                  as sender_account_age_days,
        s.avg_monthly_volume_usd            as sender_avg_monthly_volume,
        s.expected_monthly_volume_usd       as sender_expected_monthly_volume,

        -- ── Receiver attributes ───────────────────────────────────────────
        t.receiver_id,
        t.country_dest,
        t.receiver_balance_before,
        t.receiver_balance_after,
        r.risk_tier                         as receiver_risk_tier,
        r.pep_flag                          as receiver_pep_flag,
        r.sanctions_flag                    as receiver_sanctions_flag,

        -- ── Risk flags ────────────────────────────────────────────────────
        t.high_value_flag,
        t.cross_border_flag,
        t.high_risk_type_flag,
        t.is_rules_flagged,

        -- ── Composite risk indicators ─────────────────────────────────────
        case
            when t.high_value_flag
             and t.cross_border_flag
             and s.risk_tier = 'HIGH'    then 'CRITICAL'
            when t.high_value_flag
             and s.risk_tier in ('HIGH', 'MEDIUM') then 'HIGH'
            when t.cross_border_flag
             and s.pep_flag = 1          then 'HIGH'
            when t.high_risk_type_flag
             and s.sas_risk_score >= 70  then 'MEDIUM'
            else                              'LOW'
        end                                 as composite_risk_level,

        -- Amount vs expected volume ratio (spike detection seed)
        case
            when s.expected_monthly_volume_usd > 0
            then round(t.amount_usd / (s.expected_monthly_volume_usd / 30), 4)
            else null
        end                                 as amount_to_daily_expected_ratio,

        -- ── Ground truth (for model evaluation) ───────────────────────────
        t.is_fraud,

        -- ── Audit ─────────────────────────────────────────────────────────
        t._loaded_at

    from transactions t
    left join sender_profile   s on t.sender_id   = s.customer_id
    left join receiver_profile r on t.receiver_id = r.customer_id

)

select * from enriched
