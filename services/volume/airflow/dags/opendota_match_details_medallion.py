"""
DAG: opendota_match_details_medallion

Медальонный пайплайн для загрузки детальной статистики профессиональных матчей OpenDota:
  Bronze — получение сырого JSON по каждому match_id из OpenDota API, сохранение в MinIO.
  Silver — нормализация данных на уровне матча и игрока, сохранение в Parquet в MinIO.
  Gold   — UPSERT нормализованных данных батчами в Postgres DWH.

API: https://api.opendota.com/api/matches/{match_id}
Bronze-путь:  s3://datalake/opendota/match_details/match_id={id}.json
Silver-матч:  s3://datalake/silver/opendota/match_details/matches/batch_date=YYYY-MM-DD/data.parquet
Silver-игрок: s3://datalake/silver/opendota/match_details/players/batch_date=YYYY-MM-DD/data.parquet
Gold-таблицы: public.opendota_match_details, public.opendota_match_players (Postgres DWH)
Лог прогресса: public.opendota_match_details_log (pending → fetched → parsed / failed)

Расписание: каждые 10 минут (*/10 * * * *)
Батч: до 50 матчей за запуск, задержка 1.1 с между запросами (~54 req/min, лимит 60/min)
Ограничение: max_active_runs=1 для соблюдения rate limit OpenDota API
Обязательные пакеты в _PIP_ADDITIONAL_REQUIREMENTS: boto3 pyarrow requests

Автор: data-team
Создан: 2025-01-01
"""

from datetime import datetime, timedelta, timezone
import io
import json
import logging
import time

import requests
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

DAG_ID = "opendota_match_details_medallion"
MINIO_CONN_ID = "minio_default"
MINIO_BUCKET = "datalake"
BRONZE_PREFIX = "opendota/match_details"
SILVER_MATCHES_PREFIX = "silver/opendota/match_details/matches"
SILVER_PLAYERS_PREFIX = "silver/opendota/match_details/players"
POSTGRES_CONN_ID = "postgres_dwh"
LOG_TABLE = "public.opendota_match_details_log"
MATCH_DETAILS_TABLE = "public.opendota_match_details"
MATCH_PLAYERS_TABLE = "public.opendota_match_players"
OPENDOTA_API_BASE = "https://api.opendota.com"
BATCH_LIMIT = 50
REQUEST_DELAY = 1.1
UPSERT_BATCH_SIZE = 50


# ---------------------------------------------------------------------------
# Вспомогательные функции
# ---------------------------------------------------------------------------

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
        raise ImportError(
            "boto3 required: set _PIP_ADDITIONAL_REQUIREMENTS='boto3 pyarrow requests'"
        )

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


def _ensure_bucket(client):
    """Создаёт бакет MinIO, если он ещё не существует.

    Args:
        client: Инициализированный boto3 S3-клиент.
    """
    existing = [b["Name"] for b in client.list_buckets().get("Buckets", [])]
    if MINIO_BUCKET not in existing:
        client.create_bucket(Bucket=MINIO_BUCKET)


def _update_log(hook, match_ids, status, error_message=None, increment_attempt=False):
    """Обновляет статус записей в таблице лога opendota_match_details_log.

    Args:
        hook (PostgresHook): Подключение к Postgres DWH.
        match_ids (list[int]): Список match_id для обновления.
        status (str): Новый статус ('fetched', 'failed', 'parsed').
        error_message (str | None): Текст ошибки (только для статуса 'failed').
        increment_attempt (bool): Если True — увеличивает attempt_count на 1.
    """
    if not match_ids:
        return

    placeholders = ",".join(["%s"] * len(match_ids))
    attempt_expr = "attempt_count + 1" if increment_attempt else "attempt_count"

    if error_message is not None:
        sql = f"""
        UPDATE {LOG_TABLE}
        SET status = %s,
            fetched_at = NOW(),
            error_message = %s,
            attempt_count = {attempt_expr}
        WHERE match_id IN ({placeholders});
        """
        params = [status, error_message] + list(match_ids)
    else:
        sql = f"""
        UPDATE {LOG_TABLE}
        SET status = %s,
            fetched_at = NOW(),
            attempt_count = {attempt_expr}
        WHERE match_id IN ({placeholders});
        """
        params = [status] + list(match_ids)

    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
        conn.commit()


# ---------------------------------------------------------------------------
# Функции задач
# ---------------------------------------------------------------------------

def get_pending_matches(**context):
    """Запрашивает список матчей, ожидающих загрузки деталей, и инициализирует лог.

    Создаёт лог-таблицу и Gold-таблицы в Postgres, если они не существуют.
    Выполняет LEFT JOIN между opendota_pro_matches и opendota_match_details_log,
    чтобы найти матчи без записи в логе или с неудавшимися попытками (attempt_count < 3).
    Новые match_id регистрирует в лог со статусом 'pending'.

    Args:
        **context: Контекст задачи Airflow (не используется напрямую).

    Returns:
        list[int]: Список match_id для обработки в текущем батче (до BATCH_LIMIT штук).
    """
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {LOG_TABLE} (
                match_id      BIGINT PRIMARY KEY,
                status        TEXT DEFAULT 'pending',
                fetched_at    TIMESTAMP,
                error_message TEXT,
                attempt_count INTEGER DEFAULT 0
            );
            """)

            cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {MATCH_DETAILS_TABLE} (
                match_id      BIGINT PRIMARY KEY,
                radiant_win   BOOLEAN,
                duration      INTEGER,
                game_mode     INTEGER,
                patch         INTEGER,
                start_time    TIMESTAMP,
                radiant_score INTEGER,
                dire_score    INTEGER,
                league_id     INTEGER,
                series_id     INTEGER,
                series_type   INTEGER,
                _loaded_at    TIMESTAMP
            );
            """)

            cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {MATCH_PLAYERS_TABLE} (
                match_id      BIGINT,
                player_slot   INTEGER,
                account_id    BIGINT,
                hero_id       INTEGER,
                kills         INTEGER,
                deaths        INTEGER,
                assists       INTEGER,
                gold_per_min  INTEGER,
                xp_per_min    INTEGER,
                last_hits     INTEGER,
                denies        INTEGER,
                net_worth     INTEGER,
                hero_damage   INTEGER,
                tower_damage  INTEGER,
                item_0        INTEGER,
                item_1        INTEGER,
                item_2        INTEGER,
                item_3        INTEGER,
                item_4        INTEGER,
                item_5        INTEGER,
                _loaded_at    TIMESTAMP,
                PRIMARY KEY (match_id, player_slot)
            );
            """)

            cur.execute(f"""
            SELECT p.match_id
            FROM public.opendota_pro_matches p
            LEFT JOIN {LOG_TABLE} d ON p.match_id = d.match_id
            WHERE d.match_id IS NULL
               OR (d.status = 'failed' AND d.attempt_count < 3)
            ORDER BY p.start_time DESC
            LIMIT {BATCH_LIMIT};
            """)
            rows = cur.fetchall()
            match_ids = [r[0] for r in rows]

            if not match_ids:
                log.info("Нет матчей для обработки в текущем батче")
                conn.commit()
                return []

            # Вставляем только новые match_id (failed уже есть в логе)
            cur.execute(
                f"SELECT match_id FROM {LOG_TABLE} WHERE match_id = ANY(%s);",
                (match_ids,),
            )
            existing_ids = {r[0] for r in cur.fetchall()}
            new_ids = [m for m in match_ids if m not in existing_ids]

            if new_ids:
                insert_values = ",".join(f"({m},'pending',0)" for m in new_ids)
                cur.execute(f"""
                INSERT INTO {LOG_TABLE} (match_id, status, attempt_count)
                VALUES {insert_values}
                ON CONFLICT (match_id) DO NOTHING;
                """)

        conn.commit()

    log.info("Найдено %d матчей для обработки в текущем батче", len(match_ids))
    return match_ids


def has_pending_matches(**context):
    """Проверяет, есть ли матчи для обработки (используется ShortCircuitOperator).

    Читает список match_id из XCom задачи get_pending_matches. Если список пуст —
    все downstream-задачи пропускаются.

    Args:
        **context: Контекст задачи Airflow.

    Returns:
        bool: True — если список непустой, False — пропустить downstream-задачи.
    """
    match_ids = context["ti"].xcom_pull(task_ids="get_pending_matches")
    if not match_ids:
        log.info("Список матчей пуст — пропускаем downstream-задачи")
        return False
    log.info("Список содержит %d матчей — продолжаем пайплайн", len(match_ids))
    return True


def fetch_match_details_bronze(**context):
    """Получает детали каждого матча из OpenDota API и сохраняет сырой JSON в Bronze MinIO.

    Для каждого match_id из XCom выполняет GET /api/matches/{match_id}.
    Между запросами делает паузу REQUEST_DELAY секунд для соблюдения rate limit.
    При HTTP 404 — записывает статус 'failed' без увеличения счётчика и без retry.
    При других ошибках — записывает статус 'failed', увеличивает attempt_count.
    При успехе — сохраняет JSON в MinIO, обновляет статус на 'fetched'.

    Args:
        **context: Контекст задачи Airflow.

    Returns:
        list[int]: Список match_id, успешно сохранённых в Bronze-слой.

    Raises:
        AirflowException: Если список match_id отсутствует в XCom.
    """
    ti = context["ti"]
    match_ids = ti.xcom_pull(task_ids="get_pending_matches")
    if not match_ids:
        raise AirflowException("Нет match_id в XCom из get_pending_matches")

    client = _get_minio_client()
    _ensure_bucket(client)
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    session = requests.Session()
    session.headers.update({"User-Agent": "Airflow-DAG/1.0"})

    fetched_ids = []

    for i, match_id in enumerate(match_ids):
        if i > 0:
            time.sleep(REQUEST_DELAY)

        url = f"{OPENDOTA_API_BASE}/api/matches/{match_id}"
        try:
            resp = session.get(url, timeout=30)

            if resp.status_code == 404:
                log.warning("match_id=%s: HTTP 404 — пропускаем без retry", match_id)
                _update_log(
                    hook, [match_id], "failed",
                    error_message="404 not found",
                    increment_attempt=False,
                )
                continue

            resp.raise_for_status()
            data = resp.json()

        except requests.exceptions.RequestException as exc:
            log.error("match_id=%s: ошибка запроса — %s", match_id, exc)
            _update_log(
                hook, [match_id], "failed",
                error_message=str(exc),
                increment_attempt=True,
            )
            continue

        object_key = f"{BRONZE_PREFIX}/match_id={match_id}.json"
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")

        try:
            client.put_object(
                Bucket=MINIO_BUCKET,
                Key=object_key,
                Body=body,
                ContentType="application/json",
            )
        except Exception as exc:
            log.error("match_id=%s: ошибка записи в MinIO — %s", match_id, exc)
            _update_log(
                hook, [match_id], "failed",
                error_message=f"MinIO error: {exc}",
                increment_attempt=True,
            )
            continue

        _update_log(hook, [match_id], "fetched")
        fetched_ids.append(match_id)
        log.info("match_id=%s: Bronze сохранён (%d байт)", match_id, len(body))

    log.info(
        "Bronze: %d из %d матчей успешно загружено",
        len(fetched_ids), len(match_ids),
    )
    return fetched_ids


def transform_to_silver(**context):
    """Читает Bronze JSON из MinIO и сохраняет нормализованные Parquet-файлы в Silver.

    Читает список успешно загруженных match_id из XCom задачи fetch_match_details_bronze.
    Нормализует данные на два уровня:
      - match-level: агрегаты матча (1 строка на матч).
      - player-level: статистика игроков (до 10 строк на матч).
    Записывает два Parquet-файла (snappy) в MinIO с партиционированием по дате запуска.

    Args:
        **context: Контекст задачи Airflow. Использует logical_date для ключа партиции.

    Returns:
        dict: {'matches_key': str, 'players_key': str} — пути Silver-файлов в MinIO.

    Raises:
        AirflowException: Если список fetched_ids пуст или отсутствует в XCom.
        ImportError: Если pyarrow не установлен.
    """
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise ImportError(
            "pyarrow required: set _PIP_ADDITIONAL_REQUIREMENTS='boto3 pyarrow requests'"
        ) from exc

    ti = context["ti"]
    fetched_ids = ti.xcom_pull(task_ids="fetch_match_details_bronze")
    if not fetched_ids:
        raise AirflowException("Нет fetched match_id в XCom из fetch_match_details_bronze")

    client = _get_minio_client()
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)

    match_rows = []
    player_rows = []

    for match_id in fetched_ids:
        object_key = f"{BRONZE_PREFIX}/match_id={match_id}.json"
        try:
            response = client.get_object(Bucket=MINIO_BUCKET, Key=object_key)
            data = json.loads(response["Body"].read().decode("utf-8"))
        except Exception as exc:
            log.error("match_id=%s: ошибка чтения Bronze из MinIO — %s", match_id, exc)
            continue

        start_ts = data.get("start_time")
        start_dt = (
            datetime.fromtimestamp(start_ts, tz=timezone.utc).replace(tzinfo=None)
            if start_ts is not None else None
        )

        match_rows.append({
            "match_id":      int(match_id),
            "radiant_win":   data.get("radiant_win"),
            "duration":      data.get("duration"),
            "game_mode":     data.get("game_mode"),
            "patch":         data.get("patch"),
            "start_time":    start_dt,
            "radiant_score": data.get("radiant_score"),
            "dire_score":    data.get("dire_score"),
            "league_id":     data.get("leagueid"),
            "series_id":     data.get("series_id"),
            "series_type":   data.get("series_type"),
            "_loaded_at":    loaded_at,
        })

        for player in data.get("players") or []:
            player_rows.append({
                "match_id":     int(match_id),
                "player_slot":  player.get("player_slot"),
                "account_id":   player.get("account_id"),
                "hero_id":      player.get("hero_id"),
                "kills":        player.get("kills"),
                "deaths":       player.get("deaths"),
                "assists":      player.get("assists"),
                "gold_per_min": player.get("gold_per_min"),
                "xp_per_min":   player.get("xp_per_min"),
                "last_hits":    player.get("last_hits"),
                "denies":       player.get("denies"),
                "net_worth":    player.get("net_worth"),
                "hero_damage":  player.get("hero_damage"),
                "tower_damage": player.get("tower_damage"),
                "item_0":       player.get("item_0"),
                "item_1":       player.get("item_1"),
                "item_2":       player.get("item_2"),
                "item_3":       player.get("item_3"),
                "item_4":       player.get("item_4"),
                "item_5":       player.get("item_5"),
                "_loaded_at":   loaded_at,
            })

    log.info("Silver: подготовлено %d матчей, %d записей игроков", len(match_rows), len(player_rows))

    match_schema = pa.schema([
        pa.field("match_id",      pa.int64()),
        pa.field("radiant_win",   pa.bool_()),
        pa.field("duration",      pa.int32()),
        pa.field("game_mode",     pa.int32()),
        pa.field("patch",         pa.int32()),
        pa.field("start_time",    pa.timestamp("us")),
        pa.field("radiant_score", pa.int32()),
        pa.field("dire_score",    pa.int32()),
        pa.field("league_id",     pa.int32()),
        pa.field("series_id",     pa.int32()),
        pa.field("series_type",   pa.int32()),
        pa.field("_loaded_at",    pa.timestamp("us")),
    ])

    player_schema = pa.schema([
        pa.field("match_id",     pa.int64()),
        pa.field("player_slot",  pa.int32()),
        pa.field("account_id",   pa.int64()),
        pa.field("hero_id",      pa.int32()),
        pa.field("kills",        pa.int32()),
        pa.field("deaths",       pa.int32()),
        pa.field("assists",      pa.int32()),
        pa.field("gold_per_min", pa.int32()),
        pa.field("xp_per_min",   pa.int32()),
        pa.field("last_hits",    pa.int32()),
        pa.field("denies",       pa.int32()),
        pa.field("net_worth",    pa.int32()),
        pa.field("hero_damage",  pa.int32()),
        pa.field("tower_damage", pa.int32()),
        pa.field("item_0",       pa.int32()),
        pa.field("item_1",       pa.int32()),
        pa.field("item_2",       pa.int32()),
        pa.field("item_3",       pa.int32()),
        pa.field("item_4",       pa.int32()),
        pa.field("item_5",       pa.int32()),
        pa.field("_loaded_at",   pa.timestamp("us")),
    ])

    date_str = context["logical_date"].strftime("%Y-%m-%d")

    def _write_parquet(rows, schema, prefix):
        table = pa.Table.from_pylist(rows, schema=schema)
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        key = f"{prefix}/batch_date={date_str}/data.parquet"
        client.put_object(
            Bucket=MINIO_BUCKET,
            Key=key,
            Body=buf.getvalue(),
            ContentType="application/octet-stream",
        )
        log.info("Silver файл записан: s3://%s/%s", MINIO_BUCKET, key)
        return key

    matches_key = _write_parquet(match_rows, match_schema, SILVER_MATCHES_PREFIX)
    players_key = _write_parquet(player_rows, player_schema, SILVER_PLAYERS_PREFIX)

    return {"matches_key": matches_key, "players_key": players_key}


def load_to_gold(**context):
    """Загружает Silver Parquet в Gold-таблицы Postgres DWH через UPSERT батчами.

    Читает пути Silver-файлов из XCom задачи transform_to_silver.
    Выполняет UPSERT в таблицы opendota_match_details и opendota_match_players
    батчами по UPSERT_BATCH_SIZE строк — для соблюдения statement_timeout=60s в DWH.
    После успешной загрузки обновляет статус матчей в лог-таблице на 'parsed'.

    Args:
        **context: Контекст задачи Airflow.

    Returns:
        dict: {'matches_upserted': int, 'players_upserted': int}

    Raises:
        AirflowException: Если пути Silver-файлов отсутствуют в XCom.
        ImportError: Если pyarrow или psycopg2 не установлены.
    """
    try:
        import pyarrow.parquet as pq
        from psycopg2.extras import execute_values
    except ImportError as exc:
        raise ImportError("pyarrow и psycopg2 required") from exc

    ti = context["ti"]
    silver_keys = ti.xcom_pull(task_ids="transform_to_silver")
    fetched_ids = ti.xcom_pull(task_ids="fetch_match_details_bronze")
    if not silver_keys:
        raise AirflowException("Нет путей Silver-файлов в XCom из transform_to_silver")

    client = _get_minio_client()
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    def _read_parquet(key):
        response = client.get_object(Bucket=MINIO_BUCKET, Key=key)
        buf = io.BytesIO(response["Body"].read())
        return pq.read_table(buf).to_pylist()

    def _upsert_batches(conn, sql, rows, columns):
        total = 0
        for start in range(0, len(rows), UPSERT_BATCH_SIZE):
            batch = rows[start:start + UPSERT_BATCH_SIZE]
            tuples = [tuple(r[c] for c in columns) for r in batch]
            with conn.cursor() as cur:
                execute_values(cur, sql, tuples)
            conn.commit()
            total += len(batch)
        return total

    match_cols = [
        "match_id", "radiant_win", "duration", "game_mode", "patch",
        "start_time", "radiant_score", "dire_score", "league_id",
        "series_id", "series_type", "_loaded_at",
    ]
    match_update = ", ".join(f"{c} = EXCLUDED.{c}" for c in match_cols if c != "match_id")
    match_upsert_sql = f"""
    INSERT INTO {MATCH_DETAILS_TABLE} ({", ".join(match_cols)})
    VALUES %s
    ON CONFLICT (match_id) DO UPDATE SET {match_update};
    """

    player_cols = [
        "match_id", "player_slot", "account_id", "hero_id", "kills", "deaths",
        "assists", "gold_per_min", "xp_per_min", "last_hits", "denies",
        "net_worth", "hero_damage", "tower_damage",
        "item_0", "item_1", "item_2", "item_3", "item_4", "item_5", "_loaded_at",
    ]
    player_update = ", ".join(
        f"{c} = EXCLUDED.{c}" for c in player_cols if c not in ("match_id", "player_slot")
    )
    player_upsert_sql = f"""
    INSERT INTO {MATCH_PLAYERS_TABLE} ({", ".join(player_cols)})
    VALUES %s
    ON CONFLICT (match_id, player_slot) DO UPDATE SET {player_update};
    """

    match_records = _read_parquet(silver_keys["matches_key"])
    player_records = _read_parquet(silver_keys["players_key"])

    with hook.get_conn() as conn:
        matches_count = _upsert_batches(conn, match_upsert_sql, match_records, match_cols)
        players_count = _upsert_batches(conn, player_upsert_sql, player_records, player_cols)

    log.info(
        "Gold: загружено %d матчей и %d записей игроков",
        matches_count, players_count,
    )

    if fetched_ids:
        _update_log(hook, fetched_ids, "parsed")

    return {"matches_upserted": matches_count, "players_upserted": players_count}


# ---------------------------------------------------------------------------
# Определение DAG
# ---------------------------------------------------------------------------

default_args = {
    "owner": "data-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id=DAG_ID,
    description=(
        "Medallion pipeline: OpenDota match details API "
        "→ Bronze (JSON/MinIO) → Silver (Parquet/MinIO) → Gold (Postgres)"
    ),
    schedule="*/10 * * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["opendota", "postgres", "minio", "medallion"],
    doc_md=__doc__,
) as dag:
    t_get_pending = PythonOperator(
        task_id="get_pending_matches",
        python_callable=get_pending_matches,
    )
    t_check = ShortCircuitOperator(
        task_id="check_has_pending",
        python_callable=has_pending_matches,
    )
    t_bronze = PythonOperator(
        task_id="fetch_match_details_bronze",
        python_callable=fetch_match_details_bronze,
    )
    t_silver = PythonOperator(
        task_id="transform_to_silver",
        python_callable=transform_to_silver,
    )
    t_gold = PythonOperator(
        task_id="load_to_gold",
        python_callable=load_to_gold,
    )

    t_get_pending >> t_check >> t_bronze >> t_silver >> t_gold
