-- Fails if any rate is zero or negative.
select *
from {{ ref('stg_ecb_rates') }}
where units_per_eur <= 0
