{{ config(materialized='incremental', unique_key=['dataset','case_id','feature_version'],
          incremental_strategy='delete+insert', on_schema_change='fail',
          indexes=[{'columns':['dataset','case_id','feature_version'],'unique':true}]) }}
with assembled as (
 select a.dataset,a.case_id,a.date_decision,a.week_num,
   {{ literal(var('feature_version')) }}::text as feature_version,
   a.batch_id as source_batch_id,
   -- Only the application and records that contributed to its features count.
   (a.source_available_at is null
     or (s.case_id is not null and s.source_available_at is null)
     or coalesce(p.availability_assumed, false)
     or coalesce(v.availability_assumed, false)
     or coalesce(b.availability_assumed, false)) as availability_assumed,
   s.credit_amount,s.annuity,s.term_months,s.interest_rate,s.current_debt,s.active_credit_count,
   s.internal_max_dpd_12m,s.internal_late_installment_count,s.internal_total_paid,
   p.applicant_income,p.applicant_age_years,p.employment_tenure_days,
   coalesce(p.person_count,0)::double precision as person_count,
   s.annuity/nullif(case when p.applicant_income>0 then p.applicant_income end,0) as annuity_income_ratio,
   s.current_debt/nullif(case when p.applicant_income>0 then p.applicant_income end,0) as debt_income_ratio,
   coalesce(v.previous_application_count,0)::double precision as previous_application_count,
   v.previous_credit_amount_sum,v.previous_credit_amount_max,
   coalesce(v.previous_applications_in_window,0)::double precision as previous_applications_in_window,
   v.days_since_previous_application,v.previous_annuity_mean,
   coalesce(b.bureau_contract_count,0)::double precision as bureau_contract_count,
   coalesce(b.bureau_active_contract_count,0)::double precision as bureau_active_contract_count,
   b.bureau_outstanding_sum,b.bureau_overdue_sum,b.bureau_max_dpd,
   coalesce(b.bureau_overdue_contract_count,0)::double precision as bureau_overdue_contract_count,
   coalesce(b.bureau_contracts_in_window,0)::double precision as bureau_contracts_in_window,
   b.days_since_latest_bureau_credit,
   b.bureau_outstanding_sum/nullif(case when p.applicant_income>0 then p.applicant_income end,0)
      as bureau_debt_income_ratio
 from {{ ref('int_application_scope') }} a
 left join {{ ref('stg_static') }} s on s.batch_id=a.batch_id and s.dataset=a.dataset and s.case_id=a.case_id
    and (s.source_available_at is null or s.source_available_at<={{ decision_cutoff('a') }})
 left join {{ ref('int_person_features') }} p on p.batch_id=a.batch_id and p.dataset=a.dataset and p.case_id=a.case_id
 left join {{ ref('int_previous_features') }} v on v.batch_id=a.batch_id and v.dataset=a.dataset and v.case_id=a.case_id
 left join {{ ref('int_bureau_features') }} b on b.batch_id=a.batch_id and b.dataset=a.dataset and b.case_id=a.case_id
)
select *, md5((to_jsonb(assembled)-'source_batch_id')::text) as feature_hash,
       current_timestamp as computed_at
from assembled
