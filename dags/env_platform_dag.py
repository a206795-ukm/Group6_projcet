from datetime import datetime, timedelta
from pathlib import Path
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = str(Path(__file__).resolve().parents[1])

# Ensure tasks invoke the main Codespace Python/dbt environment rather than .venv_airflow
ENV_PREFIX = (
    'set -euo pipefail; '
    'export PATH="/home/codespace/.python/current/bin:$HOME/.local/bin:$PATH"; '
    f'cd "{PROJECT_DIR}"; '
    'set -a; [ -f .env ] && source .env; set +a; '
)

default_args = {
    "owner": "group6_data_eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="malaysia_env_data_platform_dag",
    description="End-to-end Bronze -> Silver (PDPA & Quality Gate) -> Gold (dbt & pgvector AI) -> RBAC/RLS pipeline",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 2 * * *",  # Daily at 02:00
    catchup=False,
    max_active_runs=1,
    tags=["tttc3213", "environment", "dbt", "pgvector", "pdpa"],
) as dag:

    # 1. Bronze ingestion (runs existing API/source ingestion scripts)
    ingest_bronze = BashOperator(
        task_id="ingest_bronze_sources",
        bash_command=(
            ENV_PREFIX
            + 'ran=0; '
            + 'for dir in src/bronze src/ingest; do '
            + '  if [ -d "$dir" ]; then '
            + '    for f in "$dir"/*.py; do '
            + '      [ -f "$f" ] && echo ">>> Running $f" && python3 "$f" && ran=$((ran+1)); '
            + '    done; '
            + '  fi; '
            + 'done; '
            + 'echo "[Bronze] Completed ($ran scripts executed)."'
        ),
    )

    # 2a. Silver cleaning: Air Pollution + Weather Forecast/Warnings
    clean_silver_env = BashOperator(
        task_id="clean_silver_weather_and_air",
        bash_command=(
            ENV_PREFIX
            + 'python3 src/silver/clean_air_pollution.py; '
            + 'for f in src/silver/*weather*.py; do '
            + '  [ -f "$f" ] && echo ">>> Running $f" && python3 "$f"; '
            + 'done'
        ),
    )

    # 2b. Silver cleaning: People Pack PDPA 2010 anonymization & quarantine
    clean_silver_people = BashOperator(
        task_id="clean_silver_people_pdpa",
        bash_command=ENV_PREFIX + "python3 src/silver/clean_people.py",
    )

    # 3. Pipeline-halting Silver Quality & PDPA Gate
    validate_silver = BashOperator(
        task_id="validate_silver_quality_gate",
        bash_command=ENV_PREFIX + "python3 src/silver/validate_silver.py",
    )

    # 4. Load validated Silver Parquet files into PostgreSQL
    load_silver_pg = BashOperator(
        task_id="load_silver_to_postgres",
        bash_command=ENV_PREFIX + "python3 src/warehouse/load_silver_to_pg.py",
    )

    # 5. Build Gold star schema & enforce Data Contract via dbt
    dbt_build_gold = BashOperator(
        task_id="dbt_build_gold_models",
        bash_command=ENV_PREFIX + 'cd dbt_env && dbt build --profiles-dir .',
    )

    # 6. Generate multilingual pre-trained embeddings & zero-shot topics in pgvector
    build_ai_vectors = BashOperator(
        task_id="build_ai_vector_embeddings",
        bash_command=ENV_PREFIX + "python3 src/vector/build_embeddings.py",
    )

    # 7. Re-apply least-privilege RBAC & Row-Level Security (RLS) + run 6 isolation tests
    enforce_security = BashOperator(
        task_id="enforce_rbac_and_rls",
        bash_command=ENV_PREFIX + "python3 src/security/setup_rbac.py",
    )

    # Task dependency graph
    ingest_bronze >> [clean_silver_env, clean_silver_people] >> validate_silver
    validate_silver >> load_silver_pg >> dbt_build_gold >> build_ai_vectors >> enforce_security
    