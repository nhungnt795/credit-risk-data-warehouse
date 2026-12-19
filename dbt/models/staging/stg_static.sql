select batch_id, dataset, case_id::bigint as case_id,
  {% for col in ['credit_amount','annuity','term_months','interest_rate','current_debt',
                'active_credit_count','internal_max_dpd_12m','internal_late_installment_count',
                'internal_total_paid'] %}
    {{ num(col) }} as {{ col }},
  {% endfor %}
  {{ availability('source_available_at') }} as source_available_at
from {{ source('bronze', 'static') }}
