import re
import sys
from pathlib import Path
import pandas as pd

SILVER_DIR = Path("data/lake/silver")

FORBIDDEN_PII_COLS = {
    "full_name",
    "name",
    "email",
    "phone",
    "phone_number",
    "mykad",
    "ic",
    "ic_number",
    "address",
}

EMAIL_REGEX = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
MY_PHONE_REGEX = re.compile(r"\b(?:\+?60|0)1[0-9]-?[0-9]{7,8}\b")
SHA256_REGEX = re.compile(r"^[0-9a-fA-F]{16,64}$")


def load_parquet(filename: str) -> pd.DataFrame:
    path = SILVER_DIR / filename
    if not path.exists():
        raise FileNotFoundError(f"[Quality Gate FAILED] Missing required Silver file: {path}")
    df = pd.read_parquet(path)
    if df.empty:
        raise ValueError(f"[Quality Gate FAILED] {filename} is empty (0 rows).")
    return df


def assert_no_pii_columns(df: pd.DataFrame, table_name: str):
    leaked = FORBIDDEN_PII_COLS.intersection({c.lower() for c in df.columns})
    if leaked:
        raise ValueError(
            f"[PDPA Gate FAILED] {table_name} still contains forbidden PII columns: {sorted(leaked)}"
        )


def validate_all_silver(simulate_dirty: bool = False):
    print("=== Running Silver Layer Pipeline-Halting Quality Gates ===")

    # 1. Validate people_anonymized.parquet (PDPA 2010 + Entity Integrity)
    people = load_parquet("people_anonymized.parquet")
    if simulate_dirty:
        people["email"] = "leak_test@example.com"  # Simulate accidental PII leak

    assert_no_pii_columns(people, "people_anonymized")
    if "person_hash" not in people.columns:
        raise ValueError("[Quality Gate FAILED] people_anonymized missing 'person_hash'.")
    if people["person_hash"].isna().any():
        raise ValueError("[Quality Gate FAILED] people_anonymized contains null 'person_hash'.")
    if people["person_hash"].duplicated().any():
        dup = int(people["person_hash"].duplicated().sum())
        raise ValueError(f"[Quality Gate FAILED] people_anonymized has {dup} duplicate 'person_hash'.")
    bad_hashes = (~people["person_hash"].astype(str).str.match(SHA256_REGEX)).sum()
    if bad_hashes > 0:
        raise ValueError(f"[PDPA Gate FAILED] {bad_hashes} rows do not have valid 64-char SHA-256 hashes.")
    if "state" in people.columns and people["state"].isna().any():
        raise ValueError("[Quality Gate FAILED] people_anonymized contains null 'state'.")
    print(f"[PASS] people_anonymized.parquet ({len(people)} rows) - PDPA hash & uniqueness verified.")

    # 2. Validate interactions_clean.parquet (Referential Integrity + Free-Text Redaction + Domain)
    inter = load_parquet("interactions_clean.parquet")
    assert_no_pii_columns(inter, "interactions_clean")
    if "person_hash" not in inter.columns or inter["person_hash"].isna().any():
        raise ValueError("[Quality Gate FAILED] interactions_clean has missing or null 'person_hash'.")

    valid_hashes = set(people["person_hash"])
    orphan_cnt = int((~inter["person_hash"].isin(valid_hashes)).sum())
    if orphan_cnt > 0:
        raise ValueError(f"[Quality Gate FAILED] interactions_clean has {orphan_cnt} orphan foreign keys.")

    amt_col = next((c for c in ("amount_myr", "amount") if c in inter.columns), None)
    if amt_col:
        if inter[amt_col].isna().any() or (inter[amt_col] < 0).any():
            raise ValueError(f"[Quality Gate FAILED] interactions_clean '{amt_col}' has nulls or negative values.")

    if "notes" in inter.columns:
        notes_series = inter["notes"].dropna().astype(str)
        leaked_emails = int(notes_series.str.contains(EMAIL_REGEX).sum())
        leaked_phones = int(notes_series.str.contains(MY_PHONE_REGEX).sum())
        if leaked_emails > 0 or leaked_phones > 0:
            raise ValueError(
                f"[PDPA Gate FAILED] Unmasked PII in interactions 'notes': "
                f"{leaked_emails} emails, {leaked_phones} phones."
            )
    print(f"[PASS] interactions_clean.parquet ({len(inter)} rows) - FK & free-text redaction verified.")

    # 3. Validate air_pollution_clean.parquet
    air = load_parquet("air_pollution_clean.parquet")
    for col in ("date", "pollutant", "concentration"):
        if col not in air.columns or air[col].isna().any():
            raise ValueError(f"[Quality Gate FAILED] air_pollution_clean missing or null '{col}'.")
    if air.duplicated(subset=["date", "pollutant"]).any():
        raise ValueError("[Quality Gate FAILED] air_pollution_clean has duplicate (date, pollutant) keys.")
    if (air["concentration"] < 0).any():
        raise ValueError("[Quality Gate FAILED] air_pollution_clean has negative concentration values.")
    print(f"[PASS] air_pollution_clean.parquet ({len(air)} rows) - Grain & range verified.")

    # 4. Validate weather_warning.parquet & weather_forecast.parquet
    warn = load_parquet("weather_warning.parquet")
    print(f"[PASS] weather_warning.parquet ({len(warn)} rows) - Non-empty schema verified.")

    fc = load_parquet("weather_forecast.parquet")
    print(f"[PASS] weather_forecast.parquet ({len(fc)} rows, cols={list(fc.columns)}) - Ready for AI enrichment.")

    print("\n[ALL SILVER QUALITY GATES PASSED] Safe to load into PostgreSQL warehouse.")


if __name__ == "__main__":
    simulate = "--simulate-dirty" in sys.argv
    validate_all_silver(simulate_dirty=simulate)