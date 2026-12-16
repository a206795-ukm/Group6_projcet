import os
from pathlib import Path
import boto3
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

load_dotenv()

SILVER_DIR = Path("data/lake/silver")
SILVER_DIR.mkdir(parents=True, exist_ok=True)

PG_USER = os.getenv("PG_USER", "de_admin")
PG_PASSWORD = os.getenv("PG_PASSWORD", "de_password")
PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "env_platform")

S3_BUCKET = os.getenv("S3_BUCKET", "lake")
s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:19000"),
    aws_access_key_id=os.getenv("S3_ACCESS_KEY", "minioadmin"),
    aws_secret_access_key=os.getenv("S3_SECRET_KEY", "minioadmin"),
)

TABLES = {
    "weather_warning": "weather_warning.parquet",
    "weather_forecast": "weather_forecast.parquet",
    "air_pollution_clean": "air_pollution_clean.parquet",
    "people_anonymized": "people_anonymized.parquet",
    "interactions_clean": "interactions_clean.parquet",
}


def map_pg_type(dtype) -> str:
    if isinstance(dtype, pd.DatetimeTZDtype):
        return "TIMESTAMPTZ"
    if pd.api.types.is_datetime64_any_dtype(dtype):
        return "TIMESTAMP"
    if pd.api.types.is_bool_dtype(dtype):
        return "BOOLEAN"
    if pd.api.types.is_integer_dtype(dtype):
        return "BIGINT"
    if pd.api.types.is_float_dtype(dtype):
        return "DOUBLE PRECISION"
    return "TEXT"


def ensure_local_parquet(filename: str) -> Path | None:
    local_path = SILVER_DIR / filename
    if local_path.exists():
        return local_path
    try:
        s3.download_file(S3_BUCKET, f"silver/{filename}", str(local_path))
        print(f"[MinIO] Downloaded fallback -> {local_path}")
        return local_path
    except Exception as e:
        print(f"[Skip] {filename} not found locally or in MinIO ({e})")
        return None


def load_df_to_postgres(conn, df: pd.DataFrame, schema: str, table_name: str):
    cols = list(df.columns)
    col_defs = ", ".join(f'"{c}" {map_pg_type(df[c].dtype)}' for c in cols)
    col_names = ", ".join(f'"{c}"' for c in cols)

    clean_df = df.astype(object).where(pd.notnull(df), None)
    rows = [
        tuple(v.to_pydatetime() if hasattr(v, "to_pydatetime") else v for v in row)
        for row in clean_df.itertuples(index=False, name=None)
    ]

    with conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{schema}"."{table_name}" CASCADE;')
        cur.execute(f'CREATE TABLE "{schema}"."{table_name}" ({col_defs});')
        if rows:
            insert_sql = f'INSERT INTO "{schema}"."{table_name}" ({col_names}) VALUES %s;'
            execute_values(cur, insert_sql, rows, page_size=1000)
        cur.execute(f'SELECT COUNT(*) FROM "{schema}"."{table_name}";')
        count = cur.fetchone()[0]
    conn.commit()
    print(f"[Loaded] {schema}.{table_name}: {count} rows")


def main():
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("CREATE EXTENSION IF NOT EXISTS vector;")
            cur.execute("CREATE SCHEMA IF NOT EXISTS silver;")
            cur.execute("CREATE SCHEMA IF NOT EXISTS gold;")
        conn.commit()
        print("[Postgres] Verified schemas 'silver', 'gold' and extension 'vector'.")

        for table_name, parquet_name in TABLES.items():
            path = ensure_local_parquet(parquet_name)
            if not path:
                continue
            df = pd.read_parquet(path)
            load_df_to_postgres(conn, df, "silver", table_name)
    finally:
        conn.close()


if __name__ == "__main__":
    main()