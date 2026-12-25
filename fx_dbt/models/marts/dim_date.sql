SELECT DISTINCT
 rate_date,
 EXTRACT(YEAR FROM rate_date)::INT AS year,
 EXTRACT(MONTH FROM rate_date):: INT AS month,
 TO_CHAR(rate_date, 'YYYY-MM') AS year_month,
 TO_CHAR(rate_date, 'FMMonth') AS month_name,
 EXTRACT(ISODOW FROM rate_date)::INT AS day_of_week,
 TO_CHAR(rate_date, 'FMDay') AS day_name
FROM {{ ref('stg_fx_rates') }} 