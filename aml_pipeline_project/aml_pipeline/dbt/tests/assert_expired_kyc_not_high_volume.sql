-- dbt/tests/assert_expired_kyc_not_high_volume.sql
-- Regulatory data quality test:
-- Customers with EXPIRED KYC must NOT have transactions above $50,000.
-- This is a real compliance rule — banks are required to block or
-- report transactions from customers with lapsed due diligence.
--
-- If this test fails, it means a data pipeline bug allowed
-- expired-KYC transactions through without flagging them.

select
    t.transaction_id,
    t.sender_id,
    t.amount_usd,
    t.sender_kyc_status,
    t.transaction_date
from {{ ref('fct_transactions') }} t
where t.sender_kyc_status = 'EXPIRED'
  and t.amount_usd > 50000
