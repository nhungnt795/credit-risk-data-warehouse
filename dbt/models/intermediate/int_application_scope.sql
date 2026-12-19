{%- set existing = adapter.get_relation(database=target.database, schema='gold',
                                        identifier='mart_application_features') if execute else none -%}
with ranked as (
 select a.*, row_number() over(partition by a.dataset,a.case_id order by b.loaded_at desc,b.batch_id desc) as rn
 from {{ ref('stg_applications') }} a
 join {{ source('ops','ingestion_batches') }} b using(batch_id,dataset)
 {% if var('batch_id') %} where a.batch_id = {{ literal(var('batch_id')) }} {% endif %}
)
select a.batch_id, a.dataset, a.case_id, a.date_decision, a.week_num, a.source_available_at
from ranked a
where rn=1
{% if existing and not flags.FULL_REFRESH and not var('force_rebuild') %}
  and not exists (
    select 1 from {{ existing }} f where f.dataset=a.dataset and f.case_id=a.case_id
      and f.feature_version={{ literal(var('feature_version')) }} and f.source_batch_id=a.batch_id
  )
{% endif %}
