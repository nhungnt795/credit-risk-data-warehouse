{{ config(materialized='view') }}
select f.dataset,f.feature_version,f.week_num,min(f.date_decision) as week_start,
 count(*) as applications, count(l.target) as labeled_applications,
 avg(l.target::double precision) as default_rate,
 avg(f.credit_amount) as avg_credit_amount,avg(f.bureau_contract_count) as avg_bureau_contract_count
from {{ ref('mart_application_features') }} f
left join {{ ref('stg_labels') }} l
 on f.source_batch_id=l.batch_id and f.dataset=l.dataset and f.case_id=l.case_id
group by 1,2,3
