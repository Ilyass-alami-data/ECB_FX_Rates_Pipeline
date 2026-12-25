SELECT 
 rate_date,
 currency_code,
 rate
FROM {{ ref('stg_fx_rates') }}
WHERE rate <= 0 