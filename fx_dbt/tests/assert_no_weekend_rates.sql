SELECT 
 rate_date,
 currency_code
FROM {{ ref('stg_fx_rates') }}
WHERE EXTRACT(ISODOW FROM rate_date) IN (6, 7) 
