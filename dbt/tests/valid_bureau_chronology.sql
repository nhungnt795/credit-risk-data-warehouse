-- Check accepted slots independently of the first-failure classification in staging.
select b.batch_id,b.dataset,b.case_id,b.num_group1,b.contract_kind
from {{ ref('stg_bureau') }} b
left join {{ ref('stg_applications') }} a using(batch_id,dataset,case_id)
where b.exclusion_reason is null
  and (
    b.event_at is null or b.snapshot_at is null or a.date_decision is null
    or b.event_at>b.snapshot_at or b.snapshot_at>a.date_decision
    or (b.contract_kind='closed' and
        (b.closed_at is null or b.closed_at not between b.event_at and b.snapshot_at))
    or b.source_available_at>{{ decision_cutoff('a') }}
  )
