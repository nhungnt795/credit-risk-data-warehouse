select a.batch_id, a.dataset, a.case_id,
 bool_or(p.source_available_at is null) as availability_assumed,
 count(*)::double precision as bureau_contract_count,
 count(*) filter(where p.contract_kind='active')::double precision as bureau_active_contract_count,
 sum(p.outstanding) as bureau_outstanding_sum,
 sum(p.overdue) as bureau_overdue_sum,
 max(p.max_dpd) as bureau_max_dpd,
 count(*) filter(where p.overdue>0)::double precision as bureau_overdue_contract_count,
 count(*) filter(where p.event_at>=a.date_decision-{{ var('lookback_days') }})::double precision as bureau_contracts_in_window,
 (max(a.date_decision)-max(p.event_at))::double precision as days_since_latest_bureau_credit
from {{ ref('int_application_scope') }} a
join {{ ref('stg_bureau') }} p using(batch_id,dataset,case_id)
where p.exclusion_reason is null
group by 1,2,3
