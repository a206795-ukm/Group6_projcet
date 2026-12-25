import json
import os
from datetime import datetime, timezone
from pathlib import Path
import boto3
from botocore.exceptions import ClientError
import requests
from dotenv import load_dotenv

load_dotenv()

BRONZE_DIR = Path("data/lake/bronze")
PEOPLE_PACK_DIR = Path("data/raw/people_pack")
BRONZE_DIR.mkdir(parents=True, exist_ok=True)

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


def upload_to_minio(local_path: Path, object_key: str):
    ensure_bucket(S3_BUCKET)
    s3.upload_file(str(local_path), S3_BUCKET, object_key)
    print(f"[MinIO] Uploaded -> s3://{S3_BUCKET}/{object_key}")

def fetch_api_to_bronze(name: str, url: str, run_ts: str):
    print(f"[API] Fetching {name} from {url} ...")
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        payload = resp.json()
        filename = f"{name}_{run_ts}.json"
        local_file = BRONZE_DIR / filename
        with open(local_file, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        record_count = len(payload) if isinstance(payload, list) else len(payload.get("data", []))
        print(f"[Local] Saved {local_file} ({record_count} records)")
        upload_to_minio(local_file, f"bronze/open_data/{filename}")
    except Exception as e:
        print(f"[Warning] Failed to fetch {name}: {e}")

def ingest_people_pack():
    required = ["people.csv", "interactions.csv"]
    missing = [str(PEOPLE_PACK_DIR / f) for f in required if not (PEOPLE_PACK_DIR / f).exists()]
    if missing:
        raise FileNotFoundError(
            f"[Error] Missing People Pack file(s): {', '.join(missing)}. "
            "Upload people.csv and interactions.csv into data/raw/people_pack/ first."
        )
    for csv_name in required:
        src_file = PEOPLE_PACK_DIR / csv_name
        dst_file = BRONZE_DIR / csv_name
        dst_file.write_bytes(src_file.read_bytes())
        print(f"[Local] Copied raw {csv_name} -> {dst_file}")
        upload_to_minio(dst_file, f"bronze/people_pack/{csv_name}")

if __name__ == "__main__":
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    # 1. 抓取马来西亚气象局天气预报、气象预警及空气污染公开数据
    endpoints = {
        "weather_forecast": "https://api.data.gov.my/weather/forecast",
        "weather_warning": "https://api.data.gov.my/weather/warning",
        "air_pollution": "https://api.data.gov.my/data-catalogue?id=air_pollution",
    }
    for name, url in endpoints.items():
        fetch_api_to_bronze(name, url, run_ts)

    # 2. 原样导入讲师发放的 People Pack 到 Bronze 层
    ingest_people_pack()
    print("\nBronze ingestion finished.")