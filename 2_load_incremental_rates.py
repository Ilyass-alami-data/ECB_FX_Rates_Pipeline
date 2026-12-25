import os
import sys

import requests
import psycopg2
from dotenv import load_dotenv

from db import get_connection

load_dotenv()

API_URL = "https://api.frankfurter.dev/v1"
CURRENCIES = ["USD", "GBP", "JPY", "CHF", "CAD", "AUD"]
START_DATE = os.getenv("START_DATE")

def get_watermark(cur):
    """Return the last loaded rate date, or None if the table is empty. """
    cur.execute("SELECT MAX(rate_date) FROM fact_fx_rates;")
    return cur.fetchone()[0]

def fetch_rates(start_date):
    """Call Frankfurter and return the rates as {date: {currency: rate}}."""
    url = f"{API_URL}/{start_date}.."
    params = {"symbols": ",".join(CURRENCIES)}
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    return response.json().get("rates", {})

def insert_rates(cur, rates, watermark):
    """Insert the new days into fact_fx_rates and return how many were added."""
    rows_loaded = 0
    for rate_date, daily_rates in sorted(rates.items()):
        if watermark is not None and rate_date <= str(watermark):
             continue
        cur.execute(
            """
            INSERT INTO fact_fx_rates (rate_date, usd, gbp, jpy, chf, cad, aud)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (rate_date) DO NOTHING;
            """,
            (
                rate_date,
                daily_rates.get("USD"),
                daily_rates.get("GBP"),
                daily_rates.get("JPY"),
                daily_rates.get("CHF"),
                daily_rates.get("CAD"),
                daily_rates.get("AUD"),
            ),
        )
        rows_loaded += cur.rowcount
    return rows_loaded    

def log_run(cur, watermark, rows_loaded, status):
    """Write one line in etl_run_log for this run."""
    cur.execute(
        """
        INSERT INTO etl_run_log (watermark_before, rows_loaded, status)
        VALUES (%s, %s, %s);
        """,
        (watermark, rows_loaded, status),
    )

def main():
    conn = None
    watermark = None
    try:
        conn = get_connection()
        cur = conn.cursor()

        watermark = get_watermark(cur)
        start_date = watermark if watermark is not None else START_DATE
        print("Watermark:", watermark, "| Start date:", start_date)

        rates = fetch_rates(start_date)
        rows_loaded = insert_rates(cur, rates, watermark)

        status = "SUCCESS" if rows_loaded > 0 else "NO_NEW_DATA"   
        log_run(cur, watermark, rows_loaded, status)
        conn.commit()
        print(f"{status}: {rows_loaded} new day(s) loaded.")

    except (requests.RequestException, psycopg2.Error)  as error: 
        print("Pipeline error:", error)
        if conn is not None:
            conn.rollback()
            log_run(conn.cursor(), watermark, 0, "FAILED")  
            conn.commit()
        sys.exit(1)

    finally:
        if conn is not None: 
            conn.close()


if __name__ == "__main__":
    main()