-- Fails if any (date, currency) pair appears more than once, i.e. a reload created duplicates.
select
    rate_date,
    currency,
    count(*) as row_count
from {{ ref('stg_ecb_rates') }}
group by rate_date, currency
having count(*) > 1
