# Source 1
import json
import os
from pathlib import Path
import boto3
from botocore.exceptions import ClientError
import pandas as pd
import requests
from dotenv import load_dotenv

load_dotenv()

BRONZE_DIR = Path("data/lake/bronze")
BRONZE_DIR.mkdir(parents=True, exist_ok=True)

S3_BUCKET = os.getenv("S3_BUCKET", "lake")
s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:19000"),
    aws_access_key_id=os.getenv("S3_ACCESS_KEY", "minioadmin"),
    aws_secret_access_key=os.getenv("S3_SECRET_KEY", "minioadmin"),
)

CSV_URL = "https://storage.data.gov.my/environment/air_pollution.csv"
API_URL = "https://api.data.gov.my/data-catalogue?id=air_pollution"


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


def upload_bronze(local_path: Path, object_key: str):
    ensure_bucket(S3_BUCKET)
    s3.upload_file(str(local_path), S3_BUCKET, object_key)
    print(f"[MinIO] Uploaded -> s3://{S3_BUCKET}/{object_key}")


def fetch_air_pollution() -> Path:
    # 1. Try direct raw CSV from official data.gov.my storage
    print(f"[Fetch] Requesting raw CSV from {CSV_URL} ...")
    try:
        resp = requests.get(CSV_URL, timeout=30)
        if resp.status_code == 200 and not resp.text.lstrip().startswith("<"):
            out_path = BRONZE_DIR / "air_pollution.csv"
            out_path.write_bytes(resp.content)
            print(f"[Saved] Raw CSV -> {out_path} ({len(resp.content):,} bytes)")
            upload_bronze(out_path, "bronze/air_pollution.csv")
            return out_path
        print(f"[Info] Direct CSV returned HTTP {resp.status_code}, falling back to API...")
    except requests.RequestException as exc:
        print(f"[Info] Direct CSV request failed ({exc}), falling back to API...")

    # 2. Fallback to official Data Catalogue API
    print(f"[Fetch] Requesting JSON from {API_URL} ...")
    resp = requests.get(API_URL, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    out_path = BRONZE_DIR / "air_pollution.json"
    out_path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[Saved] Raw JSON -> {out_path} ({len(data):,} records)")
    upload_bronze(out_path, "bronze/air_pollution.json")
    return out_path


def profile_air_pollution(raw_path: Path):
    if raw_path.suffix == ".csv":
        df = pd.read_csv(raw_path)
    else:
        df = pd.read_json(raw_path)

    print("\n=== Bronze Data Profiling: air_pollution ===")
    print(f"Shape: {df.shape[0]} rows x {df.shape[1]} columns")
    print(f"Duplicate Rows: {int(df.duplicated().sum())}")
    print("\nColumn Types & Missing Values:")
    summary = pd.DataFrame({
        "dtype": df.dtypes.astype(str),
        "null_count": df.isna().sum(),
        "null_pct": (df.isna().mean() * 100).round(2),
        "unique_values": df.nunique(dropna=True),
    })
    print(summary.to_string())

    if "date" in df.columns:
        print(f"\nDate Range: {df['date'].min()} -> {df['date'].max()}")
    if "pollutant" in df.columns:
        print(f"Pollutants: {df['pollutant'].dropna().unique().tolist()}")

    print("\nSample Rows (First 5):")
    print(df.head(5).to_string(index=False))


if __name__ == "__main__":
    raw_file = fetch_air_pollution()
    profile_air_pollution(raw_file)