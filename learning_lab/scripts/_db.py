"""Shared Postgres connection helper for the learning_lab scripts.

Reuses the same POSTGRES_CONNECTION_URL env var and psycopg3 pattern as
schema_table_creation/*.py.
"""

import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[2] / ".env")
DATABASE_URL = os.getenv("POSTGRES_CONNECTION_URL")


def get_connection():
    if not DATABASE_URL:
        raise RuntimeError(
            "POSTGRES_CONNECTION_URL is not set in .env — copy .env.example to "
            ".env and fill it in before running any learning_lab script."
        )
    return psycopg.connect(DATABASE_URL)
