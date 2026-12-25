{{ config(severity='warn') }}

WITH rates_with_previous AS (
 SELECT
  rate_date,
  currency_code,
  rate,
  LAG(rate) OVER (PARTITION BY currency_code ORDER BY rate_date) AS previous_rate
 FROM {{ ref('stg_fx_rates') }}
)  

SELECT
  rate_date,
  currency_code,
  previous_rate,
  rate,
  ROUND(ABS(rate - previous_rate) / previous_rate * 100, 2) AS change_pct
FROM rates_with_previous
WHERE previous_rate IS NOT NULL
  AND ABS(rate - previous_rate) / previous_rate > 0.10