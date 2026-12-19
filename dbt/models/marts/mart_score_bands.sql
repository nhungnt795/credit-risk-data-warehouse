{{ config(materialized='view') }}
-- Training scores are descriptive; only validation and holdout are evaluation evidence.
select s.dataset,s.feature_version,s.model_version,s.risk_band,count(*) as applications,
 avg(s.pd) as mean_pd,avg(s.score) as mean_score,avg(l.target::double precision) as observed_default_rate
from {{ source('scoring','application_scores') }} s
join {{ ref('mart_application_features') }} f
 on f.dataset=s.dataset and f.case_id=s.case_id and f.feature_version=s.feature_version
 and f.feature_hash=s.feature_hash and f.source_batch_id=s.source_batch_id
left join {{ ref('stg_labels') }} l
 on l.batch_id=s.source_batch_id and l.dataset=s.dataset and l.case_id=s.case_id
group by 1,2,3,4
