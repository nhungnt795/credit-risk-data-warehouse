select batch_id, dataset, case_id::bigint as case_id,
       {{ date_col('date_decision') }} as date_decision,
       week_num::integer as week_num
from {{ source('bronze', 'base') }}
