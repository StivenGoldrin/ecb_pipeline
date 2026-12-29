with rates as (
    select
        rate_date,
        currency,
        units_per_eur,
        lag(units_per_eur) over (partition by currency order by rate_date) as previous_units_per_eur
    from {{ ref('stg_ecb_rates') }}
)

select
    rate_date,
    currency,
    units_per_eur,
    previous_units_per_eur,
    round(100 * (units_per_eur / previous_units_per_eur - 1), 3) as change_pct
from rates
