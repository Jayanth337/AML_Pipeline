-- dbt/models/intermediate/fct_account_velocity.sql
-- Silver Layer: Account-level transaction velocity metrics
--
-- Velocity = how fast an account is moving money.
-- Sudden spikes in velocity are a core AML signal.
-- This model computes rolling 1-day, 7-day, and 30-day velocity per account.

{{
    config(
        materialized    = 'table',
        partition_by    = {
            'field':     'transaction_date',
            'data_type': 'date'
        },
        cluster_by      = ['sender_id'],
        tags            = ['silver', 'velocity', 'aml']
    )
}}

with daily_activity as (

    select
        sender_id,
        transaction_date,
        sender_risk_tier,
        sender_risk_score,

        -- Daily aggregates per sender
        count(*)                            as daily_tx_count,
        sum(amount_usd)                     as daily_tx_volume_usd,
        avg(amount_usd)                     as daily_avg_amount_usd,
        max(amount_usd)                     as daily_max_amount_usd,
        countif(cross_border_flag)          as daily_cross_border_count,
        countif(high_value_flag)            as daily_high_value_count,
        countif(composite_risk_level in ('HIGH', 'CRITICAL')) as daily_high_risk_count,
        count(distinct country_dest)        as daily_unique_destination_countries

    from {{ ref('fct_transactions') }}

    group by 1, 2, 3, 4

),

with_rolling_metrics as (

    select
        *,

        -- ── 7-day rolling window ──────────────────────────────────────────
        sum(daily_tx_count)     over (
            partition by sender_id
            order by transaction_date
            rows between 6 preceding and current row
        )                                   as rolling_7d_tx_count,

        sum(daily_tx_volume_usd) over (
            partition by sender_id
            order by transaction_date
            rows between 6 preceding and current row
        )                                   as rolling_7d_volume_usd,

        avg(daily_tx_volume_usd) over (
            partition by sender_id
            order by transaction_date
            rows between 6 preceding and current row
        )                                   as rolling_7d_avg_daily_volume,

        -- ── 30-day rolling window ─────────────────────────────────────────
        sum(daily_tx_count)     over (
            partition by sender_id
            order by transaction_date
            rows between 29 preceding and current row
        )                                   as rolling_30d_tx_count,

        sum(daily_tx_volume_usd) over (
            partition by sender_id
            order by transaction_date
            rows between 29 preceding and current row
        )                                   as rolling_30d_volume_usd,

        avg(daily_tx_volume_usd) over (
            partition by sender_id
            order by transaction_date
            rows between 29 preceding and current row
        )                                   as rolling_30d_avg_daily_volume,

        -- ── Prior day (lag for spike detection) ───────────────────────────
        lag(daily_tx_volume_usd) over (
            partition by sender_id
            order by transaction_date
        )                                   as prior_day_volume_usd,

        lag(daily_tx_count) over (
            partition by sender_id
            order by transaction_date
        )                                   as prior_day_tx_count

    from daily_activity

),

with_spike_flags as (

    select
        *,

        -- Volume spike: today's volume is > 5x the 30-day rolling average
        case
            when rolling_30d_avg_daily_volume > 0
             and daily_tx_volume_usd > (rolling_30d_avg_daily_volume * 5)
            then true
            else false
        end                                 as volume_spike_flag,

        -- Velocity spike: > 20 transactions in a single day
        case
            when daily_tx_count > 20        then true
            else false
        end                                 as velocity_spike_flag,

        -- Structuring signal: many small transactions (smurfing pattern)
        case
            when daily_tx_count >= 5
             and daily_max_amount_usd < 9000   -- Just under reporting threshold
             and daily_tx_volume_usd > 40000
            then true
            else false
        end                                 as structuring_pattern_flag

    from with_rolling_metrics

)

select * from with_spike_flags
