"""
DAG: получение списка про-матчей OpenDota и сохранение ответа в MinIO.
API: https://api.opendota.com/api/proMatches
Bucket в MinIO: datalake, префикс: opendota/pro_matches/
"""
from datetime import datetime
import json
import urllib.request

from airflow import DAG
from airflow.operators.python import PythonOperator

DAG_ID = "opendota_pro_matches_to_minio"
API_URL = "https://api.opendota.com/api/proMatches"
MINIO_ENDPOINT = "minio:9000"
MINIO_ACCESS = "tech_load"
MINIO_SECRET = "dwh12345"
MINIO_BUCKET = "datalake"
MINIO_PREFIX = "opendota/pro_matches"


def fetch_pro_matches(**context):
    """Запрашивает API OpenDota proMatches, возвращает JSON. User-Agent обязателен (иначе 403)."""
    req = urllib.request.Request(
        API_URL,
        headers={"User-Agent": "Airflow-DAG/1.0 (OpenDota data collection; +https://github.com)"},
    )
    # Таймаут 180 с и чтение по частям — из контейнера API может отдавать медленно
    with urllib.request.urlopen(req, timeout=180) as resp:
        chunks = []
        while True:
            part = resp.read(65536)
            if not part:
                break
            chunks.append(part)
        raw = b"".join(chunks).decode("utf-8")
    data = json.loads(raw)
    if not isinstance(data, list):
        raise ValueError(f"Unexpected API response: {type(data)}")
    return data


def save_to_minio(**context):
    """Сохраняет JSON ответ в MinIO (S3-совместимый API)."""
    try:
        import boto3
        from botocore.config import Config
    except ImportError:
        raise ImportError("boto3 required: set _PIP_ADDITIONAL_REQUIREMENTS=boto3 in Airflow env")

    ti = context["ti"]
    data = ti.xcom_pull(task_ids="fetch_pro_matches")
    if data is None:
        raise ValueError("No data from fetch_pro_matches")

    run_id = context["run_id"].replace(":", "-").replace(" ", "_")
    execution_date = context["logical_date"]
    date_str = execution_date.strftime("%Y-%m-%d")
    object_key = f"{MINIO_PREFIX}/date={date_str}/run_{run_id}.json"

    body = json.dumps(data, ensure_ascii=False).encode("utf-8")

    client = boto3.client(
        "s3",
        endpoint_url=f"http://{MINIO_ENDPOINT}",
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    client.put_object(Bucket=MINIO_BUCKET, Key=object_key, Body=body, ContentType="application/json")
    return object_key


with DAG(
    dag_id=DAG_ID,
    schedule=None,
    start_date=datetime(2025, 1, 1),
    tags=["opendota", "minio", "api"],
    catchup=False,
) as dag:
    fetch = PythonOperator(
        task_id="fetch_pro_matches",
        python_callable=fetch_pro_matches,
    )
    upload = PythonOperator(
        task_id="save_to_minio",
        python_callable=save_to_minio,
    )
    fetch >> upload
