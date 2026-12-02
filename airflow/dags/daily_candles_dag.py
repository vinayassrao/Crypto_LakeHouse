import os
import time
from datetime import datetime, timedelta

import psycopg2
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from psycopg2.extras import execute_values

from alerting import notify_failure

DEFAULT_PAIRS = (
    "BTC-USD,ETH-USD,SOL-USD,"
    "BTC-EUR,ETH-EUR,BTC-GBP,"
    "XRP-USD,ADA-USD,DOGE-USD"
)
PAIRS = [
    p.strip().upper()
    for p in os.getenv("CRYPTO_PAIRS", DEFAULT_PAIRS).split(",")
    if p.strip()
]

CREATE_RAW_CANDLES_SQL = """
    CREATE TABLE IF NOT EXISTS raw_candles (
        product_id  TEXT,
        candle_time TIMESTAMPTZ,
        low         DOUBLE PRECISION,
        high        DOUBLE PRECISION,
        open        DOUBLE PRECISION,
        close       DOUBLE PRECISION,
        volume      DOUBLE PRECISION,
        ingested_at TIMESTAMPTZ DEFAULT now()
    );
    CREATE INDEX IF NOT EXISTS idx_raw_candles_product_time
        ON raw_candles (product_id, candle_time DESC);
"""

INSERT_CANDLES_TEMPLATE = """
    INSERT INTO raw_candles (
        product_id, candle_time, low, high, open, close, volume
    ) VALUES %s
"""


def get_conn():
    """Connect to the warehouse Postgres (defaults to container host 'warehouse')."""
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "warehouse"),
        port=os.getenv("PG_PORT", "5432"),
        dbname=os.getenv("PG_DB", "warehouse"),
        user=os.getenv("PG_USER", "lake"),
        password=os.getenv("PG_PASSWORD", "lakepass"),
    )


def fetch_pair_candles(session: requests.Session, pair: str) -> list[tuple]:
    """Fetch daily Coinbase candles for a pair in [product_id, ts, low, high, open, close, vol]."""
    url = f"https://api.exchange.coinbase.com/products/{pair}/candles?granularity=86400"
    response = session.get(url, timeout=30)
    response.raise_for_status()
    rows = response.json()
    return [
        (pair, ts, low, high, open_, close, volume)
        for ts, low, high, open_, close, volume in rows
    ]


def fetch_and_load(**context):
    """Ensure raw_candles exists and batch-insert daily candles for all configured pairs."""
    conn = get_conn()
    try:
        with conn.cursor() as cur, requests.Session() as session:
            cur.execute(CREATE_RAW_CANDLES_SQL)
            conn.commit()

            for pair in PAIRS:
                records = fetch_pair_candles(session, pair)
                if records:
                    execute_values(
                        cur,
                        INSERT_CANDLES_TEMPLATE,
                        records,
                        template="(%s, to_timestamp(%s), %s, %s, %s, %s, %s)",
                    )
                    conn.commit()
                print(f"Loaded {len(records)} candles for {pair}")
                time.sleep(1)
    finally:
        conn.close()


with DAG(
    dag_id="daily_candles",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": notify_failure,
    },
    tags=["crypto-lakehouse", "batch"],
) as dag:
    load_candles = PythonOperator(
        task_id="fetch_and_load_candles",
        python_callable=fetch_and_load,
    )
    trigger_dbt = TriggerDagRunOperator(
        task_id="trigger_dbt_transform",
        trigger_dag_id="dbt_transform",
    )
    load_candles >> trigger_dbt
