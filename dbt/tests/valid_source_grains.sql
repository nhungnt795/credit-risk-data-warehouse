{% for name in ['applications','static','person','previous'] %}
select '{{ name }}' as source, batch_id,dataset,case_id
from {{ ref('stg_' ~ name) }}
group by batch_id,dataset,case_id{% if name in ['person','previous'] %},num_group1{% endif %}
having count(*)>1
{% if not loop.last %} union all {% endif %}
{% endfor %}
