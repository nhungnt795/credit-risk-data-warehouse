select a.batch_id, a.dataset, a.case_id,
 count(*)::double precision as person_count,
 bool_or(p.source_available_at is null) as availability_assumed,
 max(p.income) filter(where p.num_group1={{ var('applicant_group_id') }} and p.income>=0) as applicant_income,
 max(case when p.num_group1={{ var('applicant_group_id') }} and (a.date_decision-p.birth_date)/{{ var('days_per_year') }}
       between {{ var('age_min') }} and {{ var('age_max') }}
     then (a.date_decision-p.birth_date)/{{ var('days_per_year') }} end)::double precision as applicant_age_years,
 max(case when p.num_group1={{ var('applicant_group_id') }} and p.employment_start<=a.date_decision
     then a.date_decision-p.employment_start end)::double precision as employment_tenure_days
from {{ ref('int_application_scope') }} a
join {{ ref('stg_person') }} p using(batch_id,dataset,case_id)
where p.source_available_at is null or p.source_available_at<={{ decision_cutoff('a') }}
group by 1,2,3
