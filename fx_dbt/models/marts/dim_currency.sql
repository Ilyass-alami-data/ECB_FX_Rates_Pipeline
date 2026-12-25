SELECT 
  currency_code,
  currency_name,
  country
FROM (
  VALUES
    ('USD', 'US Dollar', 'United States'),
    ('GBP', 'Pound Sterling', 'United Kingdom'),
    ('JPY', 'Japanese Yen', 'Japan'),
    ('CHF', 'Swiss Franc', 'Switzerland'),
    ('CAD', 'Canadian Dollar', 'Canada'),
    ('AUD', 'Australian Dollar', 'Australia')
) AS currencies (currency_code, currency_name, country)      