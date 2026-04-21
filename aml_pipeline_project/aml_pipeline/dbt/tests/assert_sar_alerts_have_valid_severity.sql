-- dbt/tests/assert_sar_alerts_have_valid_severity.sql
-- Every SAR alert must have a recognised severity level.
-- An unknown severity would cause the case management system to
-- fail to route the alert to the correct compliance team.

select
    alert_id,
    alert_type,
    alert_severity,
    _created_at
from {{ ref('rpt_sar_alerts') }}
where alert_severity not in ('CRITICAL', 'HIGH', 'MEDIUM', 'LOW')
   or alert_severity is null
