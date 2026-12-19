-- Labels are never joined to the feature mart or scoring export.
select batch_id, dataset, case_id::bigint as case_id, nullif(target,'')::integer as target
from {{ source('bronze', 'base') }}
where dataset = 'train'
