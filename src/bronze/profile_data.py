import json
from pathlib import Path
import pandas as pd

BRONZE_DIR = Path("data/lake/bronze")

def profile_dataframe(name: str, df: pd.DataFrame):
    print("=" * 60)
    print(f"DATASET: {name}")
    print(f"Shape: {df.shape[0]} rows x {df.shape[1]} columns")
    print(f"Exact Duplicate Rows: {df.duplicated().sum()}")
    print("-" * 60)
    summary = pd.DataFrame({
        "dtype": df.dtypes.astype(str),
        "null_count": df.isnull().sum(),
        "null_pct(%)": (df.isnull().mean() * 100).round(2),
        "unique_count": df.nunique(dropna=True),
    })
    print(summary.to_string())
    print("=" * 60 + "\n")

if __name__ == "__main__":
    # 1. 剖析 People Pack CSV
    for csv_name in ["people.csv", "interactions.csv"]:
        path = BRONZE_DIR / csv_name
        if path.exists():
            df = pd.read_csv(path)
            profile_dataframe(csv_name, df)

    # 2. 剖析最新抓取的 Open Data JSON
    for json_file in sorted(BRONZE_DIR.glob("*.json")):
        with open(json_file, "r", encoding="utf-8") as f:
            raw = json.load(f)
        records = raw if isinstance(raw, list) else raw.get("data", [])
        if records:
            df_api = pd.json_normalize(records)
            profile_dataframe(json_file.name, df_api)
        else:
            print(f"[Info] {json_file.name} returned 0 records.\n")