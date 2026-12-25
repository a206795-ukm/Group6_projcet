import os
from pathlib import Path
import boto3
from botocore.exceptions import ClientError
import pandas as pd
from dotenv import load_dotenv

load_dotenv()

BRONZE_DIR = Path("data/lake/bronze")
SILVER_DIR = Path("data/lake/silver")
SILVER_DIR.mkdir(parents=True, exist_ok=True)

S3_BUCKET = os.getenv("S3_BUCKET", "lake")
s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:19000"),
    aws_access_key_id=os.getenv("S3_ACCESS_KEY", "minioadmin"),
    aws_secret_access_key=os.getenv("S3_SECRET_KEY", "minioadmin"),
)


def ensure_bucket(bucket_name: str):
    try:
        s3.head_bucket(Bucket=bucket_name)
    except ClientError as e:
        code = str(e.response.get("Error", {}).get("Code", ""))
        status = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in ("404", "NoSuchBucket", "NotFound") or status == 404:
            s3.create_bucket(Bucket=bucket_name)
            print(f"[MinIO] Created bucket -> {bucket_name}")
        else:
            raise


def upload_silver(local_path: Path, object_key: str):
    ensure_bucket(S3_BUCKET)
    s3.upload_file(str(local_path), S3_BUCKET, object_key)
    print(f"[MinIO] Uploaded -> s3://{S3_BUCKET}/{object_key}")


def load_raw_air_pollution() -> pd.DataFrame:
    csv_path = BRONZE_DIR / "air_pollution.csv"
    json_path = BRONZE_DIR / "air_pollution.json"
    if csv_path.exists():
        return pd.read_csv(csv_path)
    if json_path.exists():
        return pd.read_json(json_path)
    raise FileNotFoundError("Missing air_pollution.csv or air_pollution.json in data/lake/bronze/")


def run_quality_checks(df: pd.DataFrame, grain_cols: list[str]):
    """Hard quality gate (Core Requirement 3): raise ValueError to halt pipeline on failure."""
    if df.empty:
        raise ValueError("[Quality Gate FAILED] Cleaned air_pollution dataset is empty (0 rows).")

    for col in grain_cols + ["concentration"]:
        null_cnt = int(df[col].isna().sum())
        if null_cnt > 0:
            raise ValueError(f"[Quality Gate FAILED] Column '{col}' contains {null_cnt} null values.")

    dup_cnt = int(df.duplicated(subset=grain_cols).sum())
    if dup_cnt > 0:
        raise ValueError(f"[Quality Gate FAILED] Found {dup_cnt} duplicate grain rows on {grain_cols}.")

    if (df["concentration"] < 0).any():
        bad_cnt = int((df["concentration"] < 0).sum())
        raise ValueError(f"[Quality Gate FAILED] Found {bad_cnt} negative pollutant concentration rows.")

    if (df["concentration"] > 10000).any():
        bad_cnt = int((df["concentration"] > 10000).sum())
        raise ValueError(f"[Quality Gate FAILED] Found {bad_cnt} implausible outlier rows (> 10000).")

    print(f"[Quality Gate PASSED] {len(df)} rows verified on grain {grain_cols}.")


def clean_air_pollution():
    df = load_raw_air_pollution()
    raw_rows = len(df)
    df.columns = [c.strip().lower() for c in df.columns]

    # 1. Standardize date column
    date_col = next((c for c in ("date", "month", "timestamp") if c in df.columns), None)
    if not date_col:
        raise ValueError(f"[Quality Gate FAILED] No date column found in columns: {list(df.columns)}")

    df["date"] = pd.to_datetime(df[date_col], errors="coerce")
    df = df.dropna(subset=["date"]).copy()

    id_cols = ["date"]
    if "state" in df.columns:
        df["state"] = df["state"].astype(str).str.strip()
        id_cols.append("state")

    # 2. Normalize into tidy long schema: (date, [state], pollutant, concentration)
    if "pollutant" in df.columns:
        val_candidates = [c for c in df.columns if c not in id_cols + ["pollutant", date_col]]
        if not val_candidates:
            raise ValueError("[Quality Gate FAILED] No numeric measurement column found.")
        val_col = val_candidates[0]
        tidy = df[id_cols + ["pollutant", val_col]].rename(columns={val_col: "concentration"}).copy()
    else:
        pollutant_cols = [c for c in df.columns if c not in id_cols + [date_col]]
        tidy = df.melt(
            id_vars=id_cols,
            value_vars=pollutant_cols,
            var_name="pollutant",
            value_name="concentration",
        )

    tidy["pollutant"] = tidy["pollutant"].astype(str).str.strip().str.upper()
    tidy["concentration"] = pd.to_numeric(tidy["concentration"], errors="coerce")
    tidy = tidy.dropna(subset=["pollutant", "concentration"]).copy()

    # 3. Deduplicate on grain and derive year/month helper columns
    grain_cols = id_cols + ["pollutant"]
    tidy = tidy.drop_duplicates(subset=grain_cols).sort_values(grain_cols).reset_index(drop=True)
    tidy["year"] = tidy["date"].dt.year.astype("int64")
    tidy["month"] = tidy["date"].dt.month.astype("int64")

    # 4. Execute pipeline-halting quality checks
    run_quality_checks(tidy, grain_cols)

    out_path = SILVER_DIR / "air_pollution_clean.parquet"
    tidy.to_parquet(out_path, index=False)

    print("\n=== Silver Cleaning Audit: air_pollution ===")
    print(f"Rows: {raw_rows} raw -> {len(tidy)} clean")
    print(f"Date Span: {tidy['date'].min().date()} -> {tidy['date'].max().date()}")
    print(f"Pollutants: {sorted(tidy['pollutant'].unique().tolist())}")
    print(f"Output Columns: {list(tidy.columns)}")
    upload_silver(out_path, "silver/air_pollution_clean.parquet")


if __name__ == "__main__":
    clean_air_pollution()