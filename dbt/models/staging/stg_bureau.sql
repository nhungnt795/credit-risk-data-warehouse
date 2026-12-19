-- Two independent contract slots can coexist on one source row. Do not coalesce their dates.
with raw as (select * from {{ source('bronze', 'bureau') }}),
slots as (
select batch_id, dataset, case_id::bigint as case_id, num_group1::integer as num_group1,
  'active'::text as contract_kind,
  {{ date_col('active_start_date') }} as event_at,
  {{ date_col('active_updated') }} as snapshot_at,
  null::date as closed_at,
  coalesce({{ num('active_outstanding') }}, {{ num('active_debt_fallback') }}) as outstanding,
  {{ num('active_overdue') }} as overdue,
  {{ num('active_max_dpd') }} as max_dpd,
  {{ availability('source_available_at') }} as source_available_at
from raw
where coalesce(active_start_date,active_updated,active_outstanding,active_debt_fallback,
               active_overdue,active_max_dpd) is not null
union all
select batch_id, dataset, case_id::bigint, num_group1::integer, 'closed'::text,
  {{ date_col('closed_start_date') }}, {{ date_col('closed_updated') }}, {{ date_col('closed_at') }},
  {{ num('closed_outstanding') }}, {{ num('closed_overdue') }}, {{ num('closed_max_dpd') }},
  {{ availability('source_available_at') }}
from raw
where coalesce(closed_start_date,closed_updated,closed_at,closed_outstanding,
               closed_overdue,closed_max_dpd) is not null
)
-- One first failure per slot. Preserve rejected observations in Silver for audit.
select s.*,
  case
    when s.event_at is null then 'missing_start'
    when s.snapshot_at is null then 'missing_snapshot'
    when s.contract_kind='closed' and s.closed_at is null then 'missing_close'
    when s.event_at>s.closed_at then 'start_after_close'
    when s.event_at>s.snapshot_at then 'start_after_snapshot'
    when s.closed_at>s.snapshot_at then 'close_after_snapshot'
    when a.date_decision is null then 'missing_decision'
    when s.event_at>a.date_decision then 'future_start'
    when s.closed_at>a.date_decision then 'future_close'
    when s.snapshot_at>a.date_decision then 'future_snapshot'
    when s.source_available_at>{{ decision_cutoff('a') }} then 'late_availability'
  end as exclusion_reason
from slots s left join {{ ref('stg_applications') }} a using(batch_id,dataset,case_id)
