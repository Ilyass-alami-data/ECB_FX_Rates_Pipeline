SELECT 
  rate_date,
  currency_code,
  COUNT(*) AS row_count

FROM {{ ref('stg_fx_rates') }}
GROUP BY rate_date, currency_code
HAVING COUNT(*) > 1