"""
DAG: загрузка movies.json в PostgreSQL (dwh).
Файл ищется в каталоге DAG (movies.json) или в /datasets/movies.json.
Connection в Airflow: postgres_dwh (Host: postgres_dwh, Schema: dwh, Login: tech_load, Password: dwh88, Port: 5432).
"""
from datetime import datetime
import json
import os

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator

DAG_ID = "movies_load_json_to_pg"
# Сначала каталог DAG (файл всегда смонтирован), затем /datasets
_DAG_DIR = os.path.dirname(os.path.abspath(__file__))
JSON_PATH = next(
    (p for p in (
        os.path.join(_DAG_DIR, "movies.json"),
        "/datasets/movies.json",
    ) if os.path.isfile(p)),
    os.path.join(_DAG_DIR, "movies.json"),
)
CONN_ID = "postgres_dwh"
TABLE = "movies"
SCHEMA = "public"


def create_table_if_not_exists(**context):
    """Создаёт таблицу movies в PostgreSQL, если её ещё нет."""
    sql = f"""
    CREATE TABLE IF NOT EXISTS {SCHEMA}.{TABLE} (
        title TEXT,
        us_gross BIGINT,
        worldwide_gross BIGINT,
        us_dvd_sales BIGINT,
        production_budget BIGINT,
        release_date TEXT,
        mpaa_rating TEXT,
        running_time_min INT,
        distributor TEXT,
        source TEXT,
        major_genre TEXT,
        creative_type TEXT,
        director TEXT,
        rotten_tomatoes_rating INT,
        imdb_rating NUMERIC(3, 1),
        imdb_votes INT
    );
    """
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    conn = hook.get_conn()
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.close()


def load_json_to_pg(**context):
    """Читает JSONL и вставляет строки в таблицу movies (truncate + insert)."""
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    conn = hook.get_conn()

    with open(JSON_PATH, "r", encoding="utf-8") as f:
        rows = [json.loads(line) for line in f if line.strip()]

    columns = [
        "title", "us_gross", "worldwide_gross", "us_dvd_sales", "production_budget",
        "release_date", "mpaa_rating", "running_time_min", "distributor", "source",
        "major_genre", "creative_type", "director", "rotten_tomatoes_rating",
        "imdb_rating", "imdb_votes",
    ]
    col_to_key = {
        "title": "Title",
        "us_gross": "US_Gross",
        "worldwide_gross": "Worldwide_Gross",
        "us_dvd_sales": "US_DVD_Sales",
        "production_budget": "Production_Budget",
        "release_date": "Release_Date",
        "mpaa_rating": "MPAA_Rating",
        "running_time_min": "Running_Time_min",
        "distributor": "Distributor",
        "source": "Source",
        "major_genre": "Major_Genre",
        "creative_type": "Creative_Type",
        "director": "Director",
        "rotten_tomatoes_rating": "Rotten_Tomatoes_Rating",
        "imdb_rating": "IMDB_Rating",
        "imdb_votes": "IMDB_Votes",
    }

    with conn.cursor() as cur:
        cur.execute(f"TRUNCATE TABLE {SCHEMA}.{TABLE};")
        for obj in rows:
            values = [obj.get(col_to_key[c]) for c in columns]
            placeholders = ", ".join(["%s"] * len(columns))
            cur.execute(
                f"INSERT INTO {SCHEMA}.{TABLE} ({', '.join(columns)}) VALUES ({placeholders})",
                values,
            )
    conn.commit()
    conn.close()
    return len(rows)


with DAG(
    dag_id=DAG_ID,
    schedule=None,
    start_date=datetime(2025, 1, 1),
    tags=["movies", "postgres", "dwh"],
    catchup=False,
) as dag:
    create_table = PythonOperator(
        task_id="create_table",
        python_callable=create_table_if_not_exists,
    )
    load_data = PythonOperator(
        task_id="load_data",
        python_callable=load_json_to_pg,
    )
    create_table >> load_data
