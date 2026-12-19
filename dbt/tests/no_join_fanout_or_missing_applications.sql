with expected as (
 select distinct dataset,case_id from {{ ref('stg_applications') }}
 {% if var('batch_id') %} where batch_id={{ literal(var('batch_id')) }} {% endif %}
)
select e.* from expected e left join {{ ref('mart_application_features') }} f
 on f.dataset=e.dataset and f.case_id=e.case_id and f.feature_version={{ literal(var('feature_version')) }}
group by e.dataset,e.case_id having count(f.case_id)<>1
