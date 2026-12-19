select batch_id, dataset, case_id::bigint as case_id, num_group1::integer as num_group1,
  {{ date_col('birth_date') }} as birth_date,
  {{ date_col('employment_start') }} as employment_start,
  {{ num('income') }} as income,
  {{ availability('source_available_at') }} as source_available_at
from {{ source('bronze', 'person') }}
