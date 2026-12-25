
import sys 

import psycopg2

from db import get_connection



CREATE_FX_RATES = """
CREATE TABLE IF NOT EXISTS fact_fx_rates (
    rate_date DATE PRIMARY KEY,
    usd NUMERIC(12, 6),
    gbp NUMERIC(12, 6),
    jpy NUMERIC(12, 6),
    chf NUMERIC(12, 6),
    cad NUMERIC(12, 6),
    aud NUMERIC(12, 6),
    loaded_at TIMESTAMP NOT NULL DEFAULT NOW()
);
"""
CREATE_RUN_LOG = """
CREATE TABLE IF NOT EXISTS etl_run_log (
  run_id SERIAL PRIMARY KEY,
  run_at TIMESTAMP NOT NULL DEFAULT NOW(),
  watermark_before DATE,
  rows_loaded INTEGER NOT NULL,
  status TEXT NOT NULL
    CHECK (status IN('SUCCESS', 'NO_NEW_DATA', 'FAILED'))
);
"""
def main():
    try:
        conn = get_connection()
        cur = conn.cursor()
        cur.execute(CREATE_FX_RATES)
        cur.execute(CREATE_RUN_LOG)
        conn.commit()
        cur.close()
        conn.close()
        print("Tables fact_fx_rates and etl_run_log are ready.")
    except psycopg2.Error as error:
        print("Database error:", error)
        sys.exit(1)

if __name__ == "__main__":
    main()            
