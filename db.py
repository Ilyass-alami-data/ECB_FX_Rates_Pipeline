import os

import psycopg2
from dotenv import load_dotenv

load_dotenv()


def get_connection():
    """Open a connection to the PostgreSQL database running in Docker."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST"),
        port=os.getenv("POSTGRES_PORT"),
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
    )