# CLAUDE.md — Sandbox DB

## Обзор проекта

**Sandbox DB** — учебная песочница для изучения технологий обработки и визуализации данных.
Всё разворачивается через один `docker-compose.yml`. Никакого приложения для сборки нет — только конфиги, DAG-и и Docker.

## Структура проекта

```
sandbox_db_public/
├── docker-compose.yml          # Главный файл — все сервисы
├── sandbox_db_run.sh           # Запуск песочницы
├── sandbox_db_remove.sh        # Полное удаление
├── data/                       # Логотипы, схемы, SQL-скрипты
├── services/
│   ├── configs/                # Конфиги сервисов (Trino, Hadoop, Airflow, Superset...)
│   ├── datasets/               # Датасеты, видны всем контейнерам через volume mount
│   └── volume/                 # Persistent volumes (НЕ коммитить данные внутри)
│       ├── airflow/dags/       # DAG-файлы Airflow (Python)
│       ├── jupiterhub/         # Jupyter notebooks (*.ipynb)
│       ├── clickhouse/
│       ├── minio/
│       ├── postgres/
│       ├── grafana/
│       └── superset/
```

## Сервисы и сетевые адреса

Сеть Docker: `golos_tech`, подсеть `10.19.88.0/24`

| Сервис            | IP           | Порт | Логин     | Пароль   |
|-------------------|--------------|------|-----------|----------|
| Postgres (DWH)    | 10.19.88.101 | 5432 | tech_load | dwh88    |
| MinIO             | 10.19.88.102 | 9000 | tech_load | dwh12345 |
| ClickHouse        | 10.19.88.103 | 8123 | tech_load | dwh88    |
| Airflow Webserver | 10.19.88.104 | 8080 | airflow   | airflow  |
| Zookeeper         | 10.19.88.105 | 2181 | —         | —        |
| Kafka             | 10.19.88.106 | 9092 | user_tech | dwh88    |
| Hadoop            | 10.19.88.107 | 9870 | —         | —        |
| JupyterHub+Spark  | 10.19.88.108 | 8888 | —         | токен    |
| Superset          | 10.19.88.109 | 8088 | tech_load | dwh88    |
| Grafana           | 10.19.88.110 | 3000 | tech_load | dwh88    |
| MariaDB           | 10.19.88.112 | 3306 | admin     | admin    |
| Hive Metastore    | 10.19.88.113 | 9083 | —         | —        |
| Trino             | 10.19.88.114 | 8081 | admin     | —        |

Второй Postgres (для Airflow metadata): без фиксированного IP, имя контейнера `airflow_metadata_pg`.
Redis: имя контейнера `redis_cache`, порт 6379 (expose only).

## Ключевые команды

```bash
# Запуск песочницы (Linux/macOS)
sudo sh sandbox_db_run.sh

# Полное удаление с volumes и образами
sudo sh sandbox_db_remove.sh

# Только остановка контейнеров
sudo docker compose down

# Airflow init (если нужно переинициализировать)
sudo docker compose up airflow-init
sudo docker compose up -d

# Посмотреть статус
docker compose ps
docker compose logs <service_name>
```

## Технологический стек

- **Оркестрация**: Apache Airflow 2.10.5 (CeleryExecutor + Redis)
- **Аналитические БД**: ClickHouse 24.8.4, Trino (latest), Apache Iceberg
- **Реляционные БД**: Postgres 17 (DWH), Postgres 13 (Airflow meta), MariaDB
- **Объектное хранилище**: MinIO
- **Потоковая обработка**: Kafka + Zookeeper
- **Вычисления**: JupyterHub + PySpark (jupyter/pyspark-notebook)
- **Визуализация**: Apache Superset, Grafana
- **Hadoop-экосистема**: Hadoop HDFS, Hive Metastore

## Где что редактировать

| Задача                        | Файл/Директория                                    |
|-------------------------------|----------------------------------------------------|
| Добавить/изменить DAG         | `services/volume/airflow/dags/*.py`                |
| Jupyter notebooks             | `services/volume/jupiterhub/*.ipynb`               |
| Настройки Trino каталогов     | `services/configs/trino/catalog/*.properties`      |
| Настройки Hadoop              | `services/configs/hadoop/*.xml`                    |
| Настройки Hive Metastore      | `services/configs/hive-metastore/metastore-site.xml` |
| Superset конфиг               | `services/configs/superset/pythonpath_dev/superset_config.py` |
| JupyterHub конфиг             | `services/configs/jupiterhub/jupyter_server_config.py` |
| Переменные Airflow            | `services/configs/airflow/env`                     |
| Сервисы/порты/сеть            | `docker-compose.yml`                               |
| Датасеты для всех сервисов    | `services/datasets/`                               |

## Важные ограничения

- **IP-адреса сервисов менять нельзя без обновления всех конфигов**, которые ссылаются на них по IP
- `services/volume/*/` — данные контейнеров, не коммитить (прописано в `.gitignore`)
- Проект рассчитан на Linux/macOS; на Windows нужны правки
- Требования: RAM от 16 ГБ, диск от 20 ГБ
- `services/datasets/` монтируется во все сервисы — сюда кладут датасеты для обучения
