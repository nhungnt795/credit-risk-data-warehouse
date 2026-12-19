select batch_id, dataset, case_id::bigint as case_id, num_group1::integer as num_group1,
  {{ date_col('created_at') }} as event_at,
  {{ num('credit_amount') }} as credit_amount,
  {{ num('annuity') }} as annuity,
  {{ availability('source_available_at') }} as source_available_at
from {{ source('bronze', 'previous') }}
