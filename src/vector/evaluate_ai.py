import argparse
import os
from pathlib import Path
import pandas as pd
import psycopg2
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

EVAL_DIR = ROOT_DIR / "evaluation"
EVAL_CSV = EVAL_DIR / "ai_eval_50.csv"

VALID_LABELS = [
    "Thunderstorm Risk",
    "Rain / Showers",
    "Clear / No Rain",
    "Haze / Marine / Wind",
]


def get_connection():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "localhost"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "env_platform"),
        user=os.getenv("PG_USER", "de_admin"),
        password=os.getenv("PG_PASSWORD", "de_password"),
    )


def export_sample(n: int = 50, seed: int = 42):
    EVAL_DIR.mkdir(parents=True, exist_ok=True)
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT
                    forecast_key,
                    forecast_date,
                    location_name,
                    summary_forecast,
                    summary_when,
                    forecast_text,
                    ai_topic,
                    topic_confidence
                FROM gold.weather_forecast_embeddings;
            """)
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
        df = pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()

    if df.empty:
        raise ValueError("gold.weather_forecast_embeddings is empty. Run build_embeddings.py first.")

    # Stratified sample across predicted topics so every class is represented
    parts = []
    topic_counts = df["ai_topic"].value_counts()
    remaining = n
    for idx, (topic, count) in enumerate(topic_counts.items()):
        sub = df[df["ai_topic"] == topic]
        if idx == len(topic_counts) - 1:
            take = min(remaining, len(sub))
        else:
            share = max(1, round(n * (count / len(df))))
            take = min(share, len(sub), remaining - (len(topic_counts) - idx - 1))
        parts.append(sub.sample(n=take, random_state=seed))
        remaining -= take

    sample = pd.concat(parts, ignore_index=True).sample(frac=1.0, random_state=seed).reset_index(drop=True)
    sample.insert(0, "eval_id", range(1, len(sample) + 1))
    sample["human_label"] = ""
    sample["reviewer_notes"] = ""

    sample.to_csv(EVAL_CSV, index=False, encoding="utf-8-sig")
    print(f"[Exported] {len(sample)} stratified forecast rows -> {EVAL_CSV}")
    print("\nSample topic breakdown:")
    print(sample["ai_topic"].value_counts().to_string())
    print("\nNext step: Open evaluation/ai_eval_50.csv and fill 'human_label' using one of:")
    for lbl in VALID_LABELS:
        print(f"  - {lbl}")


def score_evaluation():
    if not EVAL_CSV.exists():
        raise FileNotFoundError(f"Evaluation file not found: {EVAL_CSV}. Run with --export first.")

    df = pd.read_csv(EVAL_CSV)
    labeled = df[df["human_label"].notna() & (df["human_label"].astype(str).str.strip() != "")].copy()

    if len(labeled) < 30:
        raise ValueError(
            f"Only {len(labeled)} rows have a 'human_label'. "
            "Course requirement asks for 30 to 50 hand-labeled texts."
        )

    labeled["ai_norm"] = labeled["ai_topic"].astype(str).str.strip().str.lower()
    labeled["human_norm"] = labeled["human_label"].astype(str).str.strip().str.lower()
    labeled["is_match"] = labeled["ai_norm"] == labeled["human_norm"]

    matches = int(labeled["is_match"].sum())
    total = len(labeled)
    acc = matches / total * 100

    print("\n=== AI Topic Tagging Manual Evaluation Report ===")
    print(f"Hand-labeled samples : {total}")
    print(f"Exact matches        : {matches} / {total}")
    print(f"Accuracy             : {acc:.2f}%")

    print("\nConfusion Matrix (Rows = Human Label, Cols = AI Predicted Topic):")
    cm = pd.crosstab(labeled["human_label"].str.strip(), labeled["ai_topic"].str.strip(), margins=True)
    print(cm.to_string())

    mismatches = labeled[~labeled["is_match"]]
    if not mismatches.empty:
        print(f"\nMismatched Cases ({len(mismatches)}):")
        print(
            mismatches[["eval_id", "summary_forecast", "human_label", "ai_topic", "topic_confidence"]]
            .to_string(index=False)
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Export or score 50-row manual AI evaluation table.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--export", action="store_true", help="Export 50 stratified forecast rows to CSV")
    group.add_argument("--score", action="store_true", help="Compute accuracy against hand-labeled CSV")
    args = parser.parse_args()

    if args.export:
        export_sample()
    else:
        score_evaluation()