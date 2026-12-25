SELECT
  rate_date,
  currency_code,
  rate,
  loaded_at
FROM {{ ref('stg_fx_rates') }}  