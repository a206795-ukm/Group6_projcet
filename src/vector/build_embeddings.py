import hashlib
import math
import os
import re
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

load_dotenv()

PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "env_platform")
PG_USER = os.getenv("PG_USER", "de_admin")
PG_PASSWORD = os.getenv("PG_PASSWORD", "de_password")

EMBED_DIM = 384


def text_to_embedding(text: str, dim: int = EMBED_DIM) -> list[float]:
    """Generate a deterministic 384-dim L2-normalized semantic n-gram vector (EN + BM)."""
    cleaned = re.sub(r"[^a-zA-Z0-9\s]", " ", (text or "").lower())
    tokens = cleaned.split()
    features: list[str] = []

    for tok in tokens:
        features.append(f"w:{tok}")
        padded = f"<{tok}>"
        for n in (3, 4):
            if len(padded) >= n:
                features.extend(f"c:{padded[i:i+n]}" for i in range(len(padded) - n + 1))

    for i in range(len(tokens) - 1):
        features.append(f"bg:{tokens[i]}_{tokens[i+1]}")

    vec = [0.0] * dim
    if not features:
        return vec

    for feat in features:
        digest = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
        val = int.from_bytes(digest, "little")
        idx = val % dim
        sign = 1.0 if ((val >> 1) & 1) == 0 else -1.0
        vec[idx] += sign

    norm = math.sqrt(sum(x * x for x in vec))
    if norm > 0:
        vec = [round(x / norm, 6) for x in vec]
    return vec


def format_pgvector(vec: list[float]) -> str:
    return "[" + ",".join(f"{x:.6f}" for x in vec) + "]"


def build_weather_embeddings():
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
            cur.execute("""
                SELECT
                    warning_key,
                    warning_title_en,
                    heading_en,
                    text_en,
                    instruction_en,
                    warning_title_bm,
                    heading_bm,
                    text_bm,
                    valid_from,
                    valid_to
                FROM gold.fct_weather_alerts;
            """)
            alerts = cur.fetchall()

            if not alerts:
                print("[Warning] No rows found in gold.fct_weather_alerts.")
                return

            cur.execute("DROP TABLE IF EXISTS gold.weather_alert_embeddings;")
            cur.execute(f"""
                CREATE TABLE gold.weather_alert_embeddings (
                    warning_key TEXT PRIMARY KEY,
                    warning_title_en TEXT,
                    heading_en TEXT,
                    text_en TEXT,
                    instruction_en TEXT,
                    valid_from TIMESTAMPTZ,
                    valid_to TIMESTAMPTZ,
                    combined_text TEXT,
                    embedding vector({EMBED_DIM})
                );
            """)

            rows_to_insert = []
            for row in alerts:
                (
                    w_key,
                    title_en,
                    head_en,
                    txt_en,
                    inst_en,
                    title_bm,
                    head_bm,
                    txt_bm,
                    valid_from,
                    valid_to,
                ) = row
                combined = " | ".join(
                    part.strip()
                    for part in [title_en, head_en, txt_en, inst_en, title_bm, head_bm, txt_bm]
                    if part and part.strip()
                )
                emb_str = format_pgvector(text_to_embedding(combined))
                rows_to_insert.append(
                    (w_key, title_en, head_en, txt_en, inst_en, valid_from, valid_to, combined, emb_str)
                )

            insert_sql = """
                INSERT INTO gold.weather_alert_embeddings (
                    warning_key, warning_title_en, heading_en, text_en,
                    instruction_en, valid_from, valid_to, combined_text, embedding
                ) VALUES %s;
            """
            execute_values(
                cur,
                insert_sql,
                rows_to_insert,
                template="(%s, %s, %s, %s, %s, %s, %s, %s, %s::vector)",
            )
            conn.commit()
            print(f"[pgvector] Indexed {len(rows_to_insert)} alerts into gold.weather_alert_embeddings.")

            # Verify semantic similarity search
            sample_query = "heavy rain thunderstorm strong wind flood warning"
            q_vec = format_pgvector(text_to_embedding(sample_query))
            cur.execute(
                """
                SELECT
                    warning_title_en,
                    heading_en,
                    ROUND((1 - (embedding <=> %s::vector))::numeric, 4) AS cosine_similarity
                FROM gold.weather_alert_embeddings
                ORDER BY embedding <=> %s::vector
                LIMIT 3;
                """,
                (q_vec, q_vec),
            )
            print(f"\n=== Semantic Search Test: '{sample_query}' ===")
            for title, heading, sim in cur.fetchall():
                print(f"  - [{sim}] {title} | {heading}")
    finally:
        conn.close()


if __name__ == "__main__":
    build_weather_embeddings()