-- Read-only demo. Run with psql; this file uses psql variables and \gset.
\set ON_ERROR_STOP on
\pset pager off
\pset null '[NULL]'
BEGIN READ ONLY;

\echo '1. Batch ledger: each batch is an immutable selected snapshot'
select batch_id,dataset,manifest->>'selected_cases' as selected_cases,loaded_at
from ops.ingestion_batches order by loaded_at;

\echo '2. Gold grain: one dataset / case / feature version'
select dataset,feature_version,count(*) as feature_rows,count(distinct case_id) as distinct_cases
from gold.mart_application_features group by 1,2 order by 1,2;

\echo '3. Duplicate feature keys: expected zero rows'
select dataset,case_id,feature_version,count(*) as copies
from gold.mart_application_features group by 1,2,3 having count(*)>1;

\echo '4. Pick an actual case with previous and bureau history; no fixed case ID'
select f.dataset as demo_dataset,f.case_id as demo_case_id,f.feature_version as demo_feature_version,
       f.source_batch_id as demo_batch_id
from gold.mart_application_features f join ops.feature_definitions d using(feature_version)
where dataset='train' and previous_application_count>0 and bureau_contract_count>0
order by d.created_at desc,case_id limit 1
\gset
\echo 'Selected case=' :demo_case_id ' batch=' :demo_batch_id ' version=' :demo_feature_version

\echo '5. Original application in PostgreSQL Bronze (raw strings)'
select batch_id,dataset,case_id,date_decision,week_num,target
from bronze.base
where batch_id=:'demo_batch_id' and dataset=:'demo_dataset' and case_id::bigint=:demo_case_id;

\echo '6. Silver application metadata and label are separate'
select * from silver.stg_applications
where batch_id=:'demo_batch_id' and dataset=:'demo_dataset' and case_id=:demo_case_id;
select * from silver.stg_labels
where batch_id=:'demo_batch_id' and dataset=:'demo_dataset' and case_id=:demo_case_id;

\echo '7. Person rows and the applicant group registered for this feature version'
select num_group1,income,birth_date,employment_start,
       num_group1=(definition->'parameters'->>'applicant_group_id')::int as is_applicant
from silver.stg_person
cross join ops.feature_definitions d
where batch_id=:'demo_batch_id' and dataset=:'demo_dataset' and case_id=:demo_case_id
  and d.feature_version=:'demo_feature_version'
order by num_group1 limit 8;

\echo '8. Previous applications: an event can be before or after the decision'
select p.num_group1,p.event_at,a.date_decision,p.source_available_at,p.credit_amount,
       p.event_at<=a.date_decision as event_not_after_decision
from silver.stg_previous p join silver.stg_applications a using(batch_id,dataset,case_id)
where p.batch_id=:'demo_batch_id' and p.dataset=:'demo_dataset' and p.case_id=:demo_case_id
order by p.event_at desc nulls last,p.num_group1 limit 12;

\echo '9. Independently recompute eligible previous count and total, then compare to Gold'
with recomputed as (
 select count(*)::double precision as eligible_count,sum(p.credit_amount) as eligible_amount
 from silver.stg_previous p
 join gold.mart_application_features f on f.dataset=p.dataset and f.case_id=p.case_id
   and f.source_batch_id=p.batch_id and f.feature_version=:'demo_feature_version'
 join ops.feature_definitions d on d.feature_version=f.feature_version
 where p.batch_id=:'demo_batch_id' and p.dataset=:'demo_dataset' and p.case_id=:demo_case_id
   and p.event_at<=f.date_decision
   and (p.source_available_at is null or p.source_available_at<=
     (f.date_decision::timestamp at time zone (d.definition->'parameters'->>'cutoff_timezone')))
)
select r.eligible_count,f.previous_application_count,
       r.eligible_count=f.previous_application_count as count_matches,
       r.eligible_amount,f.previous_credit_amount_sum,
       abs(r.eligible_amount-f.previous_credit_amount_sum)<0.000001 as sum_matches
from recomputed r cross join gold.mart_application_features f
where f.dataset=:'demo_dataset' and f.case_id=:demo_case_id
  and f.feature_version=:'demo_feature_version';

\echo '10. Bureau slots: active and closed are independent observations'
select num_group1,contract_kind,event_at,snapshot_at,closed_at,outstanding,overdue,max_dpd,exclusion_reason
from silver.stg_bureau
where batch_id=:'demo_batch_id' and dataset=:'demo_dataset' and case_id=:demo_case_id
order by num_group1,contract_kind limit 12;

\echo '10a. Compare both possible start dates against actual repayment on the same raw rows'
with dates as (
 select active_start_date::date as candidate_a,closed_start_date::date as candidate_b,closed_at::date as repaid
 from bronze.bureau where batch_id=:'demo_batch_id' and dataset=:'demo_dataset' and closed_at is not null
)
select count(*) as rows_with_repayment,
       count(candidate_a) as paired_with_active_start, count(*) filter(where candidate_a>repaid) as reversed_a,
       count(candidate_b) as paired_with_closed_start, count(*) filter(where candidate_b>repaid) as reversed_b
from dates;

\echo '10b. The first failed rule determines the exclusion reason'
select coalesce(exclusion_reason,'eligible') as reason,count(*) as slots
from silver.stg_bureau where batch_id=:'demo_batch_id' and dataset=:'demo_dataset'
group by 1 order by 2 desc;

\echo '10c. Reconcile Silver with the chosen Gold version for every application (expected zero mismatches)'
with history as (
 select case_id,count(*) as n,sum(outstanding) as balance
 from silver.stg_bureau where batch_id=:'demo_batch_id' and dataset=:'demo_dataset'
   and exclusion_reason is null group by case_id
)
select count(*) as mismatched_applications
from gold.mart_application_features f left join history h using(case_id)
where f.source_batch_id=:'demo_batch_id' and f.dataset=:'demo_dataset'
  and f.feature_version=:'demo_feature_version'
  and (f.bureau_contract_count<>coalesce(h.n,0)
    or (f.bureau_outstanding_sum is null)<>(h.balance is null)
    or abs(f.bureau_outstanding_sum-h.balance)>0.000001);

\echo '11. Final features: history already aggregated before joins'
select case_id,date_decision,feature_version,source_batch_id,
       person_count,applicant_income,credit_amount,annuity_income_ratio,
       previous_application_count,previous_credit_amount_sum,days_since_previous_application,
       bureau_contract_count,bureau_outstanding_sum,bureau_max_dpd,availability_assumed
from gold.mart_application_features
where dataset=:'demo_dataset' and case_id=:demo_case_id and feature_version=:'demo_feature_version';

\echo '12. Target must not be a column of the feature mart: expected zero rows'
select column_name from information_schema.columns
where table_schema='gold' and table_name='mart_application_features' and column_name='target';

\echo '13. Scores matching the current feature snapshot'
select s.case_id,s.feature_version,s.model_version,s.pd,s.score,s.risk_band,s.source_batch_id
from gold.application_scores s join gold.mart_application_features f
 on f.dataset=s.dataset and f.case_id=s.case_id and f.feature_version=s.feature_version
 and f.source_batch_id=s.source_batch_id and f.feature_hash=s.feature_hash
where s.dataset=:'demo_dataset' and s.case_id=:demo_case_id
  and s.feature_version=:'demo_feature_version'
order by s.model_version;

\echo '14. Operational audit: inspect the latest run; older failures remain for audit'
select batch_id,status,stage,started_at,finished_at
from ops.pipeline_runs order by started_at desc limit 5;
COMMIT;
