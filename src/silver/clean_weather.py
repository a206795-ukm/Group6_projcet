import json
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

def clean_weather_warning():
    files = sorted(BRONZE_DIR.glob("weather_warning_*.json"))
    if not files:
        print("[Skip] No weather_warning json found in Bronze.")
        return
    latest_file = files[-1]
    with open(latest_file, "r", encoding="utf-8") as f:
        raw = json.load(f)
    records = raw if isinstance(raw, list) else raw.get("data", [])
    df = pd.json_normalize(records)

    # 1. 重命名嵌套字段
    df = df.rename(columns={
        "warning_issue.issued": "issued_at",
        "warning_issue.title_en": "warning_title_en",
        "warning_issue.title_bm": "warning_title_bm",
    })

    # 2. 标准化时间戳（允许 valid_from / valid_to 为空）
    for col in ["issued_at", "valid_from", "valid_to"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce", utc=True)

    # 3. 填充缺失的防御指引并去除首尾空格
    text_cols = [
        "heading_en", "text_en", "instruction_en",
        "heading_bm", "text_bm", "instruction_bm",
        "warning_title_en", "warning_title_bm",
    ]
    for col in text_cols:
        if col in df.columns:
            df[col] = df[col].fillna("").astype(str).str.strip()

    # 4. 去重并保存为 Parquet
    dedup_keys = [c for c in ["issued_at", "heading_en", "valid_from"] if c in df.columns]
    df = df.drop_duplicates(subset=dedup_keys).reset_index(drop=True)

    out_path = SILVER_DIR / "weather_warning.parquet"
    df.to_parquet(out_path, index=False)
    print(f"[Silver] Saved {out_path} ({len(df)} rows)")
    upload_silver(out_path, "silver/weather_warning.parquet")

def clean_weather_forecast():
    files = sorted(BRONZE_DIR.glob("weather_forecast_*.json"))
    if not files:
        print("[Skip] No weather_forecast json found in Bronze.")
        return
    latest_file = files[-1]
    with open(latest_file, "r", encoding="utf-8") as f:
        raw = json.load(f)
    records = raw if isinstance(raw, list) else raw.get("data", [])
    df = pd.json_normalize(records)
    df.columns = [c.replace(".", "_") for c in df.columns]
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date
    df = df.drop_duplicates().reset_index(drop=True)

    out_path = SILVER_DIR / "weather_forecast.parquet"
    df.to_parquet(out_path, index=False)
    print(f"[Silver] Saved {out_path} ({len(df)} rows)")
    upload_silver(out_path, "silver/weather_forecast.parquet")

if __name__ == "__main__":
    clean_weather_warning()
    clean_weather_forecast()