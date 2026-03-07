"""
DAG: opendota_pro_matches_medallion

Медальонный пайплайн для загрузки данных профессиональных матчей OpenDota:
  Bronze — получение сырого JSON из OpenDota API, сохранение в MinIO без изменений.
  Silver — очистка и дедупликация, сохранение в формате Parquet в MinIO.
  Gold   — UPSERT очищенных записей в Postgres DWH.

API: https://api.opendota.com/api/proMatches
Bronze-путь: s3://datalake/opendota/pro_matches/date=YYYY-MM-DD.json
Silver-путь:  s3://datalake/silver/opendota/pro_matches/date=YYYY-MM-DD/matches.parquet
Gold-таблица: public.opendota_pro_matches (Postgres DWH, conn_id=postgres_dwh)

Расписание: ручной запуск (schedule=None)
Обязательные пакеты в _PIP_ADDITIONAL_REQUIREMENTS: boto3 pyarrow

Автор: data-team
Создан: 2025-01-01
"""
from datetime import datetime, timedelta, timezone
import io
import json
import logging

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

DAG_ID = "opendota_pro_matches_medallion"
API_ENDPOINT = "/api/proMatches"
MINIO_CONN_ID = "minio_default"
MINIO_BUCKET = "datalake"
MINIO_PREFIX = "opendota/pro_matches"
SILVER_PREFIX = "silver/opendota/pro_matches"
POSTGRES_CONN_ID = "postgres_dwh"
TARGET_TABLE = "public.opendota_pro_matches"


def _get_minio_client():
    """Создаёт и возвращает boto3 S3-клиент, настроенный для работы с MinIO.

    Учётные данные и endpoint читаются из Airflow Connection ``minio_default``,
    чтобы не хранить секреты непосредственно в коде DAG.

    Returns:
        boto3.client: Настроенный S3-клиент, указывающий на инстанс MinIO.

    Raises:
        ImportError: Если boto3 или botocore не установлены.
    """
    try:
        import boto3
        from botocore.config import Config
    except ImportError:
        raise ImportError("boto3 required: set _PIP_ADDITIONAL_REQUIREMENTS=boto3 in Airflow env")

    conn = BaseHook.get_connection(MINIO_CONN_ID)
    endpoint = f"http://{conn.host}:{conn.port}"
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=conn.login,
        aws_secret_access_key=conn.password,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def fetch_and_save_bronze(**context):
    """Получает профессиональные матчи из OpenDota API и сохраняет сырой JSON в слой Bronze MinIO.

    Выполняет запрос к эндпоинту /api/proMatches через HttpHook, сериализует ответ
    в UTF-8 JSON и записывает файл в MinIO с ключом, партиционированным по дате.
    Использование ключа на основе даты (без run_id) обеспечивает идемпотентность Bronze-слоя —
    повторный запуск DAG на ту же дату перезаписывает существующий файл.

    Args:
        **context: Контекст задачи Airflow. Использует ``logical_date`` для ключа партиции.

    Returns:
        str: Ключ объекта MinIO для записанного JSON-файла.

    Raises:
        ValueError: Если ответ API не является JSON-списком.
        AirflowException: Если загрузка в MinIO завершилась ошибкой.
    """
    http_hook = HttpHook(method="GET", http_conn_id="http_default")
    response = http_hook.run(
        endpoint=API_ENDPOINT,
        headers={"User-Agent": "Airflow-DAG/1.0"},
        extra_options={"timeout": 30},
    )

    data = response.json()
    if not isinstance(data, list):
        raise ValueError(f"Unexpected response type from API: {type(data)}")

    log.info("Fetched %d matches from OpenDota API", len(data))

    date_str = context["logical_date"].strftime("%Y-%m-%d")
    object_key = f"{MINIO_PREFIX}/date={date_str}.json"

    body = json.dumps(data, ensure_ascii=False).encode("utf-8")

    client = _get_minio_client()
    existing_buckets = [b["Name"] for b in client.list_buckets().get("Buckets", [])]
    if MINIO_BUCKET not in existing_buckets:
        client.create_bucket(Bucket=MINIO_BUCKET)

    client.put_object(Bucket=MINIO_BUCKET, Key=object_key, Body=body, ContentType="application/json")
    log.info("Bronze file written: s3://%s/%s (%d bytes)", MINIO_BUCKET, object_key, len(body))
    return object_key


def clean_and_save_silver(**context):
    """Очищает Bronze JSON и сохраняет дедуплицированный Parquet в слой Silver MinIO.

    Читает сырой JSON-файл, записанный задачей fetch_and_save_bronze (путь из XCom),
    применяет трансформации очистки и записывает Parquet-файл в Silver-префикс
    того же MinIO-бакета.

    Шаги очистки:
        - Дедупликация строк по match_id (оставляется первое вхождение).
        - Конвертация start_time (Unix int) в UTC datetime.
        - Заполнение None в radiant_name, dire_name, league_name значением 'Unknown'.
        - Добавление _loaded_at (текущая UTC-метка) и _source_file (путь Bronze-файла).

    Args:
        **context: Контекст задачи Airflow. Читает XCom из задачи save_bronze_to_minio.

    Returns:
        str: Ключ объекта MinIO для записанного Parquet-файла.

    Raises:
        AirflowException: Если ключ Bronze-объекта отсутствует в XCom или
            загруженное содержимое не удаётся разобрать как JSON.
    """
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise ImportError(
            "pyarrow required: set _PIP_ADDITIONAL_REQUIREMENTS='boto3 pyarrow'"
        ) from exc

    ti = context["ti"]
    bronze_key = ti.xcom_pull(task_ids="save_bronze_to_minio")
    if not bronze_key:
        raise AirflowException("No Bronze object key from save_bronze_to_minio XCom")

    client = _get_minio_client()

    response = client.get_object(Bucket=MINIO_BUCKET, Key=bronze_key)
    raw_data = json.loads(response["Body"].read().decode("utf-8"))

    if not isinstance(raw_data, list):
        raise AirflowException(f"Unexpected Bronze data type: {type(raw_data)}")

    seen_ids = set()
    clean_rows = []
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)

    for record in raw_data:
        match_id = record.get("match_id")
        if match_id is None or match_id in seen_ids:
            continue
        seen_ids.add(match_id)

        start_ts = record.get("start_time")
        start_dt = (
            datetime.fromtimestamp(start_ts, tz=timezone.utc).replace(tzinfo=None)
            if start_ts is not None
            else None
        )

        clean_rows.append({
            "match_id":        int(match_id),
            "duration":        record.get("duration"),
            "start_time":      start_dt,
            "radiant_team_id": record.get("radiant_team_id"),
            "dire_team_id":    record.get("dire_team_id"),
            "radiant_name":    record.get("radiant_name") or "Unknown",
            "dire_name":       record.get("dire_name") or "Unknown",
            "radiant_win":     record.get("radiant_win"),
            "leagueid":        record.get("leagueid"),
            "league_name":     record.get("league_name") or "Unknown",
            "series_id":       record.get("series_id"),
            "series_type":     record.get("series_type"),
            "game_mode":       record.get("game_mode"),
            "_loaded_at":      loaded_at,
            "_source_file":    bronze_key,
        })

    log.info(
        "Silver: %d raw records → %d after deduplication",
        len(raw_data),
        len(clean_rows),
    )

    schema = pa.schema([
        pa.field("match_id",        pa.int64()),
        pa.field("duration",        pa.int32()),
        pa.field("start_time",      pa.timestamp("us")),
        pa.field("radiant_team_id", pa.int32()),
        pa.field("dire_team_id",    pa.int32()),
        pa.field("radiant_name",    pa.string()),
        pa.field("dire_name",       pa.string()),
        pa.field("radiant_win",     pa.bool_()),
        pa.field("leagueid",        pa.int32()),
        pa.field("league_name",     pa.string()),
        pa.field("series_id",       pa.int32()),
        pa.field("series_type",     pa.int32()),
        pa.field("game_mode",       pa.int32()),
        pa.field("_loaded_at",      pa.timestamp("us")),
        pa.field("_source_file",    pa.string()),
    ])

    table = pa.Table.from_pylist(clean_rows, schema=schema)

    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    buffer.seek(0)

    date_str = context["logical_date"].strftime("%Y-%m-%d")
    silver_key = f"{SILVER_PREFIX}/date={date_str}/matches.parquet"

    client.put_object(
        Bucket=MINIO_BUCKET,
        Key=silver_key,
        Body=buffer.getvalue(),
        ContentType="application/octet-stream",
    )
    log.info("Silver file written: s3://%s/%s", MINIO_BUCKET, silver_key)
    return silver_key


def load_to_postgres_gold(**context):
    """Загружает очищенный Silver Parquet в Postgres DWH через UPSERT.

    Читает Parquet-файл, записанный задачей clean_and_save_silver (путь из XCom),
    создаёт целевую таблицу при её отсутствии и выполняет UPSERT всех строк
    с помощью INSERT ... ON CONFLICT (match_id) DO UPDATE.

    Args:
        **context: Контекст задачи Airflow. Читает XCom из задачи clean_and_save_silver.

    Returns:
        int: Количество вставленных/обновлённых строк.

    Raises:
        AirflowException: Если ключ Silver-объекта отсутствует в XCom.
    """
    try:
        import pyarrow.parquet as pq
        from psycopg2.extras import execute_values
    except ImportError as exc:
        raise ImportError("pyarrow and psycopg2 required") from exc

    ti = context["ti"]
    silver_key = ti.xcom_pull(task_ids="clean_and_save_silver")
    if not silver_key:
        raise AirflowException("No Silver object key from clean_and_save_silver XCom")

    client = _get_minio_client()

    response = client.get_object(Bucket=MINIO_BUCKET, Key=silver_key)
    buffer = io.BytesIO(response["Body"].read())
    table = pq.read_table(buffer)
    records = table.to_pylist()

    if not records:
        log.info("Gold: no records to upsert")
        return 0

    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
        match_id            BIGINT PRIMARY KEY,
        duration            INTEGER,
        start_time          TIMESTAMP,
        radiant_team_id     INTEGER,
        dire_team_id        INTEGER,
        radiant_name        TEXT,
        dire_name           TEXT,
        radiant_win         BOOLEAN,
        leagueid            INTEGER,
        league_name         TEXT,
        series_id           INTEGER,
        series_type         INTEGER,
        game_mode           INTEGER,
        _loaded_at          TIMESTAMP,
        _source_file        TEXT
    );
    """

    columns = [
        "match_id", "duration", "start_time", "radiant_team_id", "dire_team_id",
        "radiant_name", "dire_name", "radiant_win", "leagueid", "league_name",
        "series_id", "series_type", "game_mode", "_loaded_at", "_source_file",
    ]
    update_cols = [c for c in columns if c != "match_id"]
    update_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)

    upsert_sql = f"""
    INSERT INTO {TARGET_TABLE} ({", ".join(columns)})
    VALUES %s
    ON CONFLICT (match_id) DO UPDATE SET {update_clause};
    """

    rows = [tuple(r[c] for c in columns) for r in records]

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(create_sql)
            execute_values(cur, upsert_sql, rows)
        conn.commit()

    log.info("Gold: upserted %d rows into %s", len(rows), TARGET_TABLE)
    return len(rows)


default_args = {
    "owner": "data-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id=DAG_ID,
    description="Medallion pipeline: OpenDota pro matches API → MinIO Bronze → MinIO Silver (Parquet) → Postgres Gold",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["opendota", "minio", "postgres", "medallion"],
    doc_md=__doc__,
) as dag:
    bronze = PythonOperator(
        task_id="save_bronze_to_minio",
        python_callable=fetch_and_save_bronze,
    )
    silver = PythonOperator(
        task_id="clean_and_save_silver",
        python_callable=clean_and_save_silver,
    )
    gold = PythonOperator(
        task_id="load_to_postgres_gold",
        python_callable=load_to_postgres_gold,
    )
    bronze >> silver >> gold
