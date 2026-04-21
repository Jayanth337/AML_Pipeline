-- dbt/models/marts/rpt_sar_alerts.sql
-- Gold Layer: Suspicious Activity Report (SAR) Alerts
--
-- This is the primary compliance output of the pipeline.
-- Each row = one alert that a compliance analyst must review.
--
-- In a real bank, this feeds a case management system.
-- SAR filing is a legal requirement under FinCEN / FATF / FCA rules.

{{
    config(
        materialized    = 'table',
        partition_by    = {
            'field':     'alert_date',
            'data_type': 'date'
        },
        cluster_by      = ['alert_type', 'risk_tier'],
        tags            = ['gold', 'compliance', 'sar']
    )
}}

with transaction_alerts as (

    -- Alert type 1: High composite risk transaction
    select
        t.transaction_id                        as entity_id,
        'TRANSACTION'                           as entity_type,
        t.transaction_date                      as alert_date,
        'HIGH_RISK_TRANSACTION'                 as alert_type,
        t.composite_risk_level                  as alert_severity,
        t.sender_id                             as primary_customer_id,
        t.sender_risk_tier                      as risk_tier,
        t.amount_usd,
        t.country_origin,
        t.country_dest,
        t.transaction_type,
        concat(
            'High risk transaction detected. ',
            'Amount: $', cast(round(t.amount_usd, 2) as string), '. ',
            'Type: ', t.transaction_type, '. ',
            'Risk level: ', t.composite_risk_level, '. ',
            'Cross-border: ', cast(t.cross_border_flag as string), '.'
        )                                       as alert_narrative,
        t.is_fraud                              as confirmed_fraud,
        current_timestamp()                     as _created_at

    from {{ ref('fct_transactions') }} t
    where t.composite_risk_level in ('HIGH', 'CRITICAL')

),

velocity_alerts as (

    -- Alert type 2: Account velocity / volume spike
    select
        v.sender_id                             as entity_id,
        'ACCOUNT'                               as entity_type,
        v.transaction_date                      as alert_date,
        case
            when v.structuring_pattern_flag then 'STRUCTURING_PATTERN'
            when v.volume_spike_flag        then 'VOLUME_SPIKE'
            when v.velocity_spike_flag      then 'VELOCITY_SPIKE'
        end                                     as alert_type,
        case
            when v.sender_risk_tier = 'HIGH'    then 'CRITICAL'
            when v.structuring_pattern_flag     then 'HIGH'
            else 'MEDIUM'
        end                                     as alert_severity,
        v.sender_id                             as primary_customer_id,
        v.sender_risk_tier                      as risk_tier,
        v.daily_tx_volume_usd                   as amount_usd,
        null                                    as country_origin,
        null                                    as country_dest,
        null                                    as transaction_type,
        concat(
            'Unusual account activity detected. ',
            'Daily volume: $', cast(round(v.daily_tx_volume_usd, 2) as string), '. ',
            'Daily tx count: ', cast(v.daily_tx_count as string), '. ',
            '30d avg daily volume: $', cast(round(coalesce(v.rolling_30d_avg_daily_volume, 0), 2) as string), '. ',
            case when v.structuring_pattern_flag then 'Possible structuring (smurfing) pattern detected. ' else '' end,
            case when v.volume_spike_flag        then 'Volume spike: >5x 30-day average. '                else '' end,
            case when v.velocity_spike_flag      then 'Velocity spike: >20 transactions in one day. '     else '' end
        )                                       as alert_narrative,
        null                                    as confirmed_fraud,
        current_timestamp()                     as _created_at

    from {{ ref('fct_account_velocity') }} v
    where v.volume_spike_flag
       or v.velocity_spike_flag
       or v.structuring_pattern_flag

),

all_alerts as (

    select * from transaction_alerts
    union all
    select * from velocity_alerts

),

deduplicated as (

    -- If same customer triggers multiple alert types on same day,
    -- keep the highest severity one
    select
        * except(row_num)
    from (
        select
            *,
            row_number() over (
                partition by primary_customer_id, alert_date, entity_id
                order by
                    case alert_severity
                        when 'CRITICAL' then 1
                        when 'HIGH'     then 2
                        when 'MEDIUM'   then 3
                        else                 4
                    end
            ) as row_num
        from all_alerts
    )
    where row_num = 1

),

final as (

    select
        {{ dbt_utils.generate_surrogate_key(['entity_id', 'alert_date', 'alert_type']) }} as alert_id,
        entity_id,
        entity_type,
        alert_date,
        alert_type,
        alert_severity,
        primary_customer_id,
        risk_tier,
        amount_usd,
        country_origin,
        country_dest,
        transaction_type,
        alert_narrative,
        coalesce(confirmed_fraud, 0)            as confirmed_fraud,

        -- SAR filing recommendation
        case
            when alert_severity = 'CRITICAL'    then 'FILE_SAR_IMMEDIATELY'
            when alert_severity = 'HIGH'        then 'REVIEW_AND_FILE'
            when alert_severity = 'MEDIUM'      then 'MONITOR'
            else                                     'LOG_ONLY'
        end                                     as sar_recommendation,

        -- Status for case management
        'OPEN'                                  as case_status,
        _created_at

    from deduplicated

)

select * from final
