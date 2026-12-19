{% for name in ['static','person','previous','bureau'] %}
select '{{ name }}' as source,p.batch_id,p.dataset,p.case_id
from {{ ref('stg_' ~ name) }} p
left join {{ ref('stg_applications') }} a using(batch_id,dataset,case_id)
where a.case_id is null
{% if not loop.last %} union all {% endif %}
{% endfor %}
