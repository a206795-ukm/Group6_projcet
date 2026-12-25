import hashlib
import os
import re
from pathlib import Path
import boto3
from botocore.exceptions import ClientError
import pandas as pd
from dotenv import load_dotenv

load_dotenv()

BRONZE_DIR = Path("data/lake/bronze")
SILVER_DIR = Path("data/lake/silver")
SILVER_DIR.mkdir(parents=True, exist_ok=True)

PII_SALT = os.getenv("PII_SALT", "").strip()
if not PII_SALT or "replace_with" in PII_SALT:
    raise ValueError("Please set a valid custom PII_SALT in .env before running anonymization.")

S3_BUCKET = os.getenv("S3_BUCKET", "lake")
s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:19000"),
    aws_access_key_id=os.getenv("S3_ACCESS_KEY", "minioadmin"),
    aws_secret_access_key=os.getenv("S3_SECRET_KEY", "minioadmin"),
)

# Match direct personal identifiers while preserving geographic analysis columns (state, district, etc.)
DIRECT_PII_PATTERN = re.compile(
    r"(^|_)(name|fullname|first|last|email|mail|phone|mobile|tel|contact|"
    r"ic|nric|mykad|passport|address|street|dob|birth|birthdate|bank|card)($|_)",
    re.IGNORECASE,
)
SAFE_PREFIXES = ("state", "city", "district", "region", "location", "area", "station", "channel", "category")
PERSON_ID_CANDIDATES = ["person_id", "user_id", "customer_id", "member_id", "citizen_id", "resident_id", "id"]

# Redact any residual emails, Malaysian NRICs, or mobile numbers inside free-text fields (e.g., notes)
EMAIL_RE = re.compile(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}")
NRIC_RE = re.compile(r"\b\d{6}-?\d{2}-?\d{4}\b")
MY_PHONE_RE = re.compile(r"(?:\+?60|0)1[0-9]-?\d{7,8}\b")


def salted_hash(value) -> str | None:
    if pd.isna(value):
        return None
    text = str(value).strip()
    if not text or text.lower() == "nan":
        return None
    if text.endswith(".0") and text[:-2].isdigit():
        text = text[:-2]
    return hashlib.sha256(f"{PII_SALT}:{text}".encode("utf-8")).hexdigest()[:16]


def scrub_free_text(series: pd.Series) -> pd.Series:
    s = series.fillna("").astype(str).str.strip()
    s = s.str.replace(EMAIL_RE, "[REDACTED_EMAIL]", regex=True)
    s = s.str.replace(NRIC_RE, "[REDACTED_NRIC]", regex=True)
    s = s.str.replace(MY_PHONE_RE, "[REDACTED_PHONE]", regex=True)
    return s


def is_direct_pii_col(col: str) -> bool:
    c = col.lower()
    if any(p in c for p in SAFE_PREFIXES):
        return False
    return bool(DIRECT_PII_PATTERN.search(c))


def detect_person_id_col(columns: list[str], preferred: str | None = None) -> str | None:
    lower_map = {c.lower(): c for c in columns}
    if preferred and preferred.lower() in lower_map:
        return lower_map[preferred.lower()]
    for cand in PERSON_ID_CANDIDATES:
        if cand in lower_map:
            return lower_map[cand]
    return None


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


def clean_people() -> str | None:
    src = BRONZE_DIR / "people.csv"
    if not src.exists():
        raise FileNotFoundError(
            f"[Error] Missing {src}. Upload people.csv to data/raw/people_pack/ "
            "and run src/bronze/ingest_bronze.py first."
        )

    df = pd.read_csv(src)
    orig_rows = len(df)
    id_col = detect_person_id_col(list(df.columns))

    # 1. Hash primary key with salt to create a consistent joinable pseudonymous ID
    if id_col:
        df.insert(0, "person_hash", df[id_col].apply(salted_hash))
        df = df.drop(columns=[id_col])

    # 2. Drop direct PII columns (PDPA 2010 data minimization)
    pii_cols = [c for c in df.columns if c != "person_hash" and is_direct_pii_col(c)]
    df = df.drop(columns=pii_cols)

    # 3. Clean remaining text/date columns and deduplicate
    for col in df.select_dtypes(include="object").columns:
        if col == "person_hash":
            continue
        if any(k in col.lower() for k in ("date", "time", "created", "updated")):
            parsed = pd.to_datetime(df[col], errors="coerce")
            if parsed.notna().mean() > 0.5:
                df[col] = parsed
                continue
        df[col] = scrub_free_text(df[col])

    dedup_subset = ["person_hash"] if "person_hash" in df.columns else None
    df = df.drop_duplicates(subset=dedup_subset).reset_index(drop=True)

    out_path = SILVER_DIR / "people_anonymized.parquet"
    df.to_parquet(out_path, index=False)

    print("\n=== PDPA 2010 Anonymization Audit: people.csv ===")
    print(f"Rows: {orig_rows} raw -> {len(df)} deduplicated")
    print(f"Hashed Join Key: {id_col} -> person_hash")
    print(f"Dropped PII Columns: {pii_cols}")
    print(f"Retained Analytical Columns: {list(df.columns)}")
    upload_silver(out_path, "silver/people_anonymized.parquet")
    return id_col


def clean_interactions(people_id_col: str | None):
    src = BRONZE_DIR / "interactions.csv"
    if not src.exists():
        raise FileNotFoundError(
            f"[Error] Missing {src}. Upload interactions.csv to data/raw/people_pack/ "
            "and run src/bronze/ingest_bronze.py first."
        )

    df = pd.read_csv(src)
    orig_rows = len(df)

    # Match foreign key to people.csv (skip interactions' own interaction_id)
    fk_candidates = [c for c in PERSON_ID_CANDIDATES if c != "id"]
    fk_col = None
    lower_map = {c.lower(): c for c in df.columns}
    if people_id_col and people_id_col.lower() != "id" and people_id_col.lower() in lower_map:
        fk_col = lower_map[people_id_col.lower()]
    else:
        for cand in fk_candidates:
            if cand in lower_map:
                fk_col = lower_map[cand]
                break

    if fk_col:
        df.insert(0, "person_hash", df[fk_col].apply(salted_hash))
        df = df.drop(columns=[fk_col])

    pii_cols = [c for c in df.columns if c != "person_hash" and is_direct_pii_col(c)]
    df = df.drop(columns=pii_cols)

    for col in df.select_dtypes(include="object").columns:
        if col == "person_hash":
            continue
        if any(k in col.lower() for k in ("date", "time", "created", "updated", "timestamp")):
            parsed = pd.to_datetime(df[col], errors="coerce")
            if parsed.notna().mean() > 0.5:
                df[col] = parsed
                continue
        df[col] = scrub_free_text(df[col])

    df = df.drop_duplicates().reset_index(drop=True)

    # Quarantine orphan foreign keys (Referential Integrity Gate)
    quarantine_dir = Path("data/lake/quarantine")
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    valid_hashes = set(pd.read_parquet(SILVER_DIR / "people_anonymized.parquet")["person_hash"])
    valid_mask = df["person_hash"].isin(valid_hashes)
    orphans_df = df[~valid_mask].copy()
    if not orphans_df.empty:
        orphans_df.to_parquet(quarantine_dir / "interactions_orphans.parquet", index=False)
        print(f"[Quarantine] Isolated {len(orphans_df)} orphan rows -> data/lake/quarantine/interactions_orphans.parquet")
    df = df[valid_mask].copy()

    # Clean and quarantine invalid amount_myr values
    df["amount_myr"] = pd.to_numeric(df["amount_myr"], errors="coerce")
    neg_mask = df["amount_myr"] < 0
    if neg_mask.any():
        neg_df = df[neg_mask].copy()
        neg_df.to_parquet(quarantine_dir / "interactions_negative_amount.parquet", index=False)
        print(f"[Quarantine] Isolated {len(neg_df)} negative amount rows -> data/lake/quarantine/interactions_negative_amount.parquet")
        df = df[~neg_mask].copy()

    null_amt_cnt = int(df["amount_myr"].isna().sum())
    if null_amt_cnt > 0:
        df["amount_myr"] = df["amount_myr"].fillna(0.0)
        print(f"[Clean] Filled {null_amt_cnt} null amount_myr values with 0.0")

    out_path = SILVER_DIR / "interactions_clean.parquet"
    df.to_parquet(out_path, index=False)

    print("\n=== PDPA 2010 Anonymization Audit: interactions.csv ===")
    print(f"Rows: {orig_rows} raw -> {len(df)} deduplicated")
    print(f"Hashed Join Key: {fk_col} -> person_hash")
    print(f"Dropped PII Columns: {pii_cols}")
    print(f"Retained Analytical Columns: {list(df.columns)}")
    upload_silver(out_path, "silver/interactions_clean.parquet")


if __name__ == "__main__":
    people_id = clean_people()
    clean_interactions(people_id)
    print("\nSilver People Pack anonymization finished.")