-- dbt/models/marts/rpt_daily_risk_summary.sql
-- Gold Layer: Daily risk summary report
--
-- This is what a compliance dashboard or BI tool would consume.
-- Aggregates transaction risk metrics by day and risk tier.

{{
    config(
        materialized    = 'table',
        partition_by    = {
            'field':     'report_date',
            'data_type': 'date'
        },
        cluster_by      = ['risk_tier'],
        tags            = ['gold', 'reporting', 'compliance']
    )
}}

with transaction_metrics as (

    select
        transaction_date                    as report_date,
        sender_risk_tier                    as risk_tier,
        country_origin,

        -- Volume metrics
        count(*)                            as total_transactions,
        sum(amount_usd)                     as total_volume_usd,
        avg(amount_usd)                     as avg_transaction_usd,
        max(amount_usd)                     as max_transaction_usd,

        -- Risk metrics
        countif(is_fraud = 1)               as confirmed_fraud_count,
        countif(composite_risk_level = 'CRITICAL') as critical_risk_count,
        countif(composite_risk_level = 'HIGH')     as high_risk_count,
        countif(is_rules_flagged = 1)       as rules_flagged_count,
        countif(high_value_flag)            as high_value_count,
        countif(cross_border_flag)          as cross_border_count,

        -- Amounts
        sum(case when is_fraud = 1 then amount_usd else 0 end) as fraud_volume_usd,
        sum(case when composite_risk_level in ('HIGH', 'CRITICAL') then amount_usd else 0 end) as high_risk_volume_usd,

        -- Rates
        safe_divide(
            countif(is_fraud = 1),
            count(*)
        )                                   as fraud_rate,

        safe_divide(
            countif(composite_risk_level in ('HIGH', 'CRITICAL')),
            count(*)
        )                                   as high_risk_rate

    from {{ ref('fct_transactions') }}

    group by 1, 2, 3

),

with_prior_day as (

    select
        *,

        -- Day-over-day change in high risk count
        lag(high_risk_count) over (
            partition by risk_tier, country_origin
            order by report_date
        )                                   as prior_day_high_risk_count,

        lag(total_volume_usd) over (
            partition by risk_tier, country_origin
            order by report_date
        )                                   as prior_day_volume_usd

    from transaction_metrics

),

final as (

    select
        report_date,
        risk_tier,
        country_origin,
        total_transactions,
        total_volume_usd,
        avg_transaction_usd,
        max_transaction_usd,
        confirmed_fraud_count,
        critical_risk_count,
        high_risk_count,
        rules_flagged_count,
        high_value_count,
        cross_border_count,
        fraud_volume_usd,
        high_risk_volume_usd,
        round(fraud_rate * 100, 4)          as fraud_rate_pct,
        round(high_risk_rate * 100, 4)      as high_risk_rate_pct,

        -- Alerts: day-over-day spike
        case
            when prior_day_high_risk_count > 0
             and high_risk_count > prior_day_high_risk_count * 2
            then true
            else false
        end                                 as high_risk_spike_alert,

        -- Audit
        current_timestamp()                 as _dbt_run_at

    from with_prior_day

)

select * from final
