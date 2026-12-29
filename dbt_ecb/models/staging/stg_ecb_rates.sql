select
    rate_date,
    currency,
    rate as units_per_eur,
    1 / rate as eur_per_unit,
    loaded_at
from {{ source('raw', 'ecb_rates') }}
