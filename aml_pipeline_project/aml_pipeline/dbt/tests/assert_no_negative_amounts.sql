-- dbt/tests/assert_no_negative_amounts.sql
-- Custom DBT test: No transaction should have a negative amount.
-- A negative amount indicates a data pipeline error, not a refund.
-- (Refunds have their own transaction type.)
--
-- DBT runs this as: SELECT * FROM ... WHERE condition_fails
-- If this query returns ANY rows, the test FAILS and the build stops.

select
    transaction_id,
    amount_usd,
    transaction_type,
    _loaded_at
from {{ ref('fct_transactions') }}
where amount_usd < 0
