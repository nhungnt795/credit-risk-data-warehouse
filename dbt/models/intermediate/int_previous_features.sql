select a.batch_id, a.dataset, a.case_id,
 bool_or(p.source_available_at is null) as availability_assumed,
 count(*)::double precision as previous_application_count,
 sum(p.credit_amount) as previous_credit_amount_sum,
 max(p.credit_amount) as previous_credit_amount_max,
 count(*) filter(where p.event_at>=a.date_decision-{{ var('lookback_days') }})::double precision as previous_applications_in_window,
 (max(a.date_decision)-max(p.event_at))::double precision as days_since_previous_application,
 avg(p.annuity) as previous_annuity_mean
from {{ ref('int_application_scope') }} a
join {{ ref('stg_previous') }} p using(batch_id,dataset,case_id)
where p.event_at<=a.date_decision
  and (p.source_available_at is null or p.source_available_at<={{ decision_cutoff('a') }})
group by 1,2,3
