{% set currencies = ['usd', 'gbp', 'jpy', 'chf', 'cad', 'aud'] %}

{% for currency in currencies %}
SELECT
    rate_date,
    '{{ currency | upper }}' AS currency_code,
    {{ currency }} AS rate,
    loaded_at
FROM {{ source('fx_raw', 'fact_fx_rates') }}
{% if not loop.last %}UNION ALL{% endif %}
{% endfor %}