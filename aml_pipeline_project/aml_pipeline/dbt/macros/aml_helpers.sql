-- dbt/macros/aml_helpers.sql
-- Reusable SQL macros for the AML pipeline.
-- Using macros avoids copy-pasting logic across models
-- and makes changes easier to propagate.

-- ─── Macro: Risk score to tier ────────────────────────────────────────────────
-- Converts a numeric risk score (0–100) to a named tier.
-- Centralises the threshold logic so changing thresholds
-- requires editing one macro, not every model.

{% macro score_to_risk_tier(score_column) %}
    case
        when {{ score_column }} >= 70 then 'HIGH'
        when {{ score_column }} >= 40 then 'MEDIUM'
        when {{ score_column }} >= 0  then 'LOW'
        else 'UNKNOWN'
    end
{% endmacro %}


-- ─── Macro: Amount band ───────────────────────────────────────────────────────
-- Buckets transaction amounts for reporting aggregations.

{% macro amount_band(amount_column) %}
    case
        when {{ amount_column }} >= 1_000_000 then '1M+'
        when {{ amount_column }} >= 100_000   then '100K–1M'
        when {{ amount_column }} >= 10_000    then '10K–100K'
        when {{ amount_column }} >= 1_000     then '1K–10K'
        else                                       '<1K'
    end
{% endmacro %}


-- ─── Macro: Is transaction high risk type ─────────────────────────────────────
-- TRANSFER and CASH_OUT are the two types most associated with
-- money laundering in the PaySim dataset (and in real banking data).

{% macro is_high_risk_type(type_column) %}
    {{ type_column }} in ('TRANSFER', 'CASH_OUT')
{% endmacro %}


-- ─── Macro: Compliance audit columns ─────────────────────────────────────────
-- Adds standard audit columns to every Gold model.
-- These are required for regulatory audit trails.

{% macro compliance_audit_cols() %}
    current_timestamp()     as _dbt_inserted_at,
    '{{ invocation_id }}'   as _dbt_invocation_id,
    '{{ this.name }}'       as _dbt_model_name
{% endmacro %}


-- ─── Macro: Safe divide ───────────────────────────────────────────────────────
-- Avoids division by zero errors in rate calculations.

{% macro safe_rate(numerator, denominator) %}
    case
        when {{ denominator }} = 0 or {{ denominator }} is null
        then null
        else round({{ numerator }} / {{ denominator }}, 6)
    end
{% endmacro %}
