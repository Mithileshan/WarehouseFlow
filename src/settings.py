import os
from pathlib import Path


def db_config():
    return {
        "host": os.getenv("DB_HOST", "db"),
        "port": int(os.getenv("DB_PORT", "5432")),
        "dbname": os.getenv("DB_NAME", "warehouse"),
        "user": os.getenv("DB_USER", "warehouse"),
        "password": os.getenv("DB_PASSWORD", "warehouse"),
    }


def evidence_dir():
    return Path(os.getenv("EVIDENCE_DIR", "/opt/airflow/evidence"))


def sources_dir():
    return evidence_dir() / "lake" / "sources"


def project_dir():
    return Path(os.getenv("PROJECT_DIR", "/opt/airflow/project"))
