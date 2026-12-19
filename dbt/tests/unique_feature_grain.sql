select dataset,case_id,feature_version from {{ ref('mart_application_features') }}
group by 1,2,3 having count(*)<>1
