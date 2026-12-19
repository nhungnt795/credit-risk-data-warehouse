-- The application itself must exist at decision time. A late base row blocks the batch.
select a.batch_id, a.dataset, a.case_id
from {{ ref('stg_applications') }} a
where a.source_available_at > {{ decision_cutoff('a') }}
{% if var('batch_id') %} and a.batch_id = {{ literal(var('batch_id')) }} {% endif %}
