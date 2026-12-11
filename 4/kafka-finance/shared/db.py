from __future__ import annotations

import os

import psycopg


def connect():
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "kafka_finance"),
        user=os.getenv("POSTGRES_USER", "kafka"),
        password=os.getenv("POSTGRES_PASSWORD", "kafka"),
    )