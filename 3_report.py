import sys
from datetime import date 

import psycopg2

from db import get_connection

CURRENCIES = ["usd", "gbp", "jpy", "chf", "cad", "aud"]
FRESHNESS_LIMIT_DAYS = 4 

def check_freshness(cur):
    cur.execute("""
         SELECT rate_date, usd, gbp, jpy, chf, cad, aud
         FROM fact_fx_rates
         ORDER BY rate_date DESC
         LIMIT 1
    """)
    latest = cur.fetchone()

    if latest is None:
        print("ERROR: fact_fx_rates is empty.")
        return None

    age_days = (date.today() - latest[0]).days
    print(f"Latest rate date: {latest[0]} ({age_days}) days old")

    if age_days > FRESHNESS_LIMIT_DAYS:
        print(f"ALERT: date is older than {FRESHNESS_LIMIT_DAYS} days.")
    else:
        print("Freshness OK.")    

    return latest     

def print_extremes(cur):
    print("Min / max over the loaded period:")
    for currency in CURRENCIES:
        cur.execute(f"SELECT MIN({currency}), MAX({currency}) FROM fact_fx_rates")
        low, high = cur.fetchone()
        print(f" {currency.upper()}: min = {low} | max = {high}")

def print_ytd_change(cur, latest):
    cur.execute("""
       SELECT rate_date, usd, gbp, jpy, chf, cad, aud
       FROM fact_fx_rates
       ORDER BY rate_date ASC
       LIMIT 1
    """)
    first = cur.fetchone()

    print(f"Change from {first[0]} to {latest[0]}:")
    for i, currency in enumerate(CURRENCIES, start=1):
        start_value = first[i]
        end_value = latest[i]
        change_pct = (end_value - start_value) / start_value * 100
        print(f" {currency.upper()}: {start_value} -> {end_value} ({change_pct:+.2f}%)")

def print_monthly_averages(cur):
    cur.execute("""
        SELECT TO_CHAR(rate_date, 'YYYY-MM') AS month,
               COUNT(*),
               ROUND(AVG(usd), 4), ROUND(AVG(gbp), 4), ROUND(AVG(jpy), 4),
               ROUND(AVG(chf), 4), ROUND(AVG(cad), 4), ROUND(AVG(aud), 4)
        FROM fact_fx_rates
        GROUP  BY month
        ORDER by month        
    """)
    print("Monthly averages:")
    for row in cur.fetchall():
        print(f"  {row[0]} ({row[1]} days) | USD={row[2]} | GBP={row[3]} | JPY={row[4]} | CHF={row[5]} | CAD={row[6]} | AUD={row[7]}")

def main():
    conn = None
    try:
        conn = get_connection()
        cur = conn.cursor()

        latest = check_freshness(cur)
        if latest is None:
            sys.exit(1)

        print_extremes(cur)
        print_ytd_change(cur, latest)
        print_monthly_averages(cur)
    except psycopg2.Error as error:
        print(f"ERROR: database problem: {error}")
        sys.exit(1)
    finally:
        if conn is not None:
            conn.close()

if __name__ == "__main__":
    main()                        