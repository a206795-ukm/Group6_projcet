import hashlib
import os
from functools import lru_cache
from pathlib import Path
import numpy as np
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from sentence_transformers import SentenceTransformer

ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

MODEL_NAME = os.getenv("EMBEDDING_MODEL", "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2")
EMBEDDING_DIM = 384

# Multilingual (BM + EN) anchor descriptions for zero-shot topic tagging
TOPIC_ANCHORS = {
    "Thunderstorm Risk": (
        "Ribut petir di beberapa tempat, ribut petir di satu dua tempat, "
        "kilat, guruh, angin kencang, thunderstorm, severe storm, lightning warning"
    ),
    "Rain / Showers": (
        "Hujan di beberapa tempat, hujan di satu dua tempat, hujan lebat, "
        "hujan renyai, kawasan pedalaman hujan, rain, wet weather, rain showers"
    ),
    "Clear / No Rain": (
        "Tiada hujan, cuaca cerah, cuaca baik, kering, tidak hujan, "
        "no rain, clear sky, fair dry sunny weather"
    ),
    "Haze / Marine / Wind": (
        "Berjerebu, jerebu, angin kencang dan laut bergelora, ombak besar, "
        "haze, smoky poor air quality, strong winds and rough seas"
    ),
}


def get_connection():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "localhost"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "env_platform"),
        user=os.getenv("PG_USER", "de_admin"),
        password=os.getenv("PG_PASSWORD", "de_password"),
    )


@lru_cache(maxsize=1)
def get_model() -> SentenceTransformer:
    print(f"[AI Model] Loading pre-trained model: {MODEL_NAME} ...")
    return SentenceTransformer(MODEL_NAME, device="cpu")


@lru_cache(maxsize=1)
def get_topic_matrix() -> tuple[list[str], np.ndarray]:
    model = get_model()
    labels = list(TOPIC_ANCHORS.keys())
    anchors = [TOPIC_ANCHORS[k] for k in labels]
    vecs = model.encode(anchors, normalize_embeddings=True, show_progress_bar=False)
    return labels, np.asarray(vecs, dtype=np.float32)


def text_to_embedding(text: str) -> list[float]:
    """Encode a single query/document into a normalized 384-dim vector (used by Streamlit too)."""
    model = get_model()
    vec = model.encode([text or ""], normalize_embeddings=True, show_progress_bar=False)[0]
    return vec.tolist()


def format_pgvector(vec: list[float] | np.ndarray) -> str:
    return "[" + ",".join(f"{float(x):.6f}" for x in vec) + "]"


def encode_and_classify_batch(texts: list[str]) -> tuple[np.ndarray, list[str], list[float]]:
    """Deduplicate texts for fast CPU inference, then map embeddings and zero-shot tags back."""
    model = get_model()
    topic_labels, topic_matrix = get_topic_matrix()

    unique_texts = list(dict.fromkeys(texts))
    print(f"[AI Batch] Encoding {len(unique_texts)} unique texts (mapped to {len(texts)} total rows)...")
    unique_vecs = model.encode(
        unique_texts,
        batch_size=64,
        normalize_embeddings=True,
        show_progress_bar=False,
    )
    unique_vecs = np.asarray(unique_vecs, dtype=np.float32)

    # Cosine similarity = dot product since embeddings are L2-normalized
    sim_matrix = unique_vecs @ topic_matrix.T
    best_idx = np.argmax(sim_matrix, axis=1)
    best_scores = np.max(sim_matrix, axis=1)

    lookup = {
        txt: (unique_vecs[i], topic_labels[int(best_idx[i])], float(best_scores[i]))
        for i, txt in enumerate(unique_texts)
    }

    all_vecs = np.vstack([lookup[t][0] for t in texts])
    all_topics = [lookup[t][1] for t in texts]
    all_scores = [lookup[t][2] for t in texts]
    return all_vecs, all_topics, all_scores


def build_weather_alert_embeddings(conn):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT
                warning_key,
                COALESCE(warning_title_en, ''),
                COALESCE(heading_en, ''),
                COALESCE(text_en, ''),
                COALESCE(warning_title_bm, ''),
                COALESCE(text_bm, '')
            FROM gold.fct_weather_alerts;
        """)
        rows = cur.fetchall()

        cur.execute("DROP TABLE IF EXISTS gold.weather_alert_embeddings;")
        cur.execute(f"""
            CREATE TABLE gold.weather_alert_embeddings (
                warning_key TEXT PRIMARY KEY,
                warning_title_en TEXT,
                heading_en TEXT,
                text_en TEXT,
                warning_title_bm TEXT,
                ai_topic TEXT,
                topic_confidence DOUBLE PRECISION,
                embedding vector({EMBEDDING_DIM})
            );
        """)

        if not rows:
            print("[Alerts] No weather alerts found to embed.")
            return

        combined_texts = [
            f"{r[1]}. {r[2]}. {r[3]} | {r[4]}. {r[5]}".strip() for r in rows
        ]
        vecs, topics, scores = encode_and_classify_batch(combined_texts)

        records = [
            (
                r[0], r[1], r[2], r[3], r[4],
                topics[i], round(scores[i], 4), format_pgvector(vecs[i]),
            )
            for i, r in enumerate(rows)
        ]

        execute_values(
            cur,
            """
            INSERT INTO gold.weather_alert_embeddings (
                warning_key, warning_title_en, heading_en, text_en,
                warning_title_bm, ai_topic, topic_confidence, embedding
            ) VALUES %s;
            """,
            records,
            template="(%s, %s, %s, %s, %s, %s, %s, %s::vector)",
        )
        print(f"[Gold Vector] Stored {len(records)} rows -> gold.weather_alert_embeddings")


def build_weather_forecast_embeddings(conn):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT
                CAST(date AS DATE) AS forecast_date,
                COALESCE(CAST(location_location_id AS TEXT), '') AS location_id,
                COALESCE(CAST(location_location_name AS TEXT), '') AS location_name,
                COALESCE(CAST(summary_forecast AS TEXT), '') AS summary_forecast,
                COALESCE(CAST(summary_when AS TEXT), '') AS summary_when,
                COALESCE(CAST(morning_forecast AS TEXT), '') AS morning_forecast,
                COALESCE(CAST(afternoon_forecast AS TEXT), '') AS afternoon_forecast,
                COALESCE(CAST(night_forecast AS TEXT), '') AS night_forecast,
                min_temp,
                max_temp
            FROM silver.weather_forecast
            ORDER BY forecast_date, location_id;
        """)
        rows = cur.fetchall()

        cur.execute("DROP TABLE IF EXISTS gold.weather_forecast_embeddings;")
        cur.execute(f"""
            CREATE TABLE gold.weather_forecast_embeddings (
                forecast_key TEXT PRIMARY KEY,
                forecast_date DATE,
                location_id TEXT,
                location_name TEXT,
                summary_forecast TEXT,
                summary_when TEXT,
                morning_forecast TEXT,
                afternoon_forecast TEXT,
                night_forecast TEXT,
                min_temp DOUBLE PRECISION,
                max_temp DOUBLE PRECISION,
                forecast_text TEXT,
                ai_topic TEXT,
                topic_confidence DOUBLE PRECISION,
                embedding vector({EMBEDDING_DIM})
            );
        """)

        if not rows:
            raise ValueError("[AI Error] silver.weather_forecast returned 0 rows.")

        # Use summary_forecast for clean topic classification without dilution from dry periods
        topic_inputs = []
        search_texts = []
        for r in rows:
            loc_name, summary, when_txt = r[2], r[3], r[4]
            topic_inputs.append(summary if summary else f"{r[5]} {r[6]} {r[7]}".strip())
            when_part = f" ({when_txt})" if when_txt and when_txt.lower() != "nan" else ""
            search_texts.append(f"{summary}{when_part} - {loc_name}".strip())

        # Compute embeddings on search_texts, and classify topics from summary_forecast embeddings
        search_vecs, _, _ = encode_and_classify_batch(search_texts)
        _, topics, scores = encode_and_classify_batch(topic_inputs)

        records = []
        seen_keys = set()
        for i, r in enumerate(rows):
            raw_key = f"{r[0]}|{r[1]}|{i}"
            fkey = hashlib.md5(raw_key.encode("utf-8")).hexdigest()
            if fkey in seen_keys:
                continue
            seen_keys.add(fkey)

            min_t = None if r[8] is None or (isinstance(r[8], float) and np.isnan(r[8])) else float(r[8])
            max_t = None if r[9] is None or (isinstance(r[9], float) and np.isnan(r[9])) else float(r[9])

            records.append((
                fkey, r[0], r[1], r[2], r[3], r[4],
                r[5], r[6], r[7], min_t, max_t,
                search_texts[i], topics[i], round(scores[i], 4),
                format_pgvector(search_vecs[i]),
            ))

        execute_values(
            cur,
            """
            INSERT INTO gold.weather_forecast_embeddings (
                forecast_key, forecast_date, location_id, location_name,
                summary_forecast, summary_when, morning_forecast, afternoon_forecast,
                night_forecast, min_temp, max_temp, forecast_text,
                ai_topic, topic_confidence, embedding
            ) VALUES %s;
            """,
            records,
            template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::vector)",
            page_size=500,
        )

        # Create cosine similarity index and print topic distribution
        cur.execute("""
            CREATE INDEX idx_forecast_emb_hnsw
            ON gold.weather_forecast_embeddings
            USING hnsw (embedding vector_cosine_ops);
        """)

        cur.execute("""
            SELECT ai_topic, COUNT(*) AS cnt, ROUND(AVG(topic_confidence)::numeric, 4) AS avg_conf
            FROM gold.weather_forecast_embeddings
            GROUP BY ai_topic
            ORDER BY cnt DESC;
        """)
        print(f"[Gold Vector] Stored {len(records)} rows -> gold.weather_forecast_embeddings")
        print("\n=== AI Topic Distribution (gold.weather_forecast_embeddings) ===")
        for topic, cnt, avg_conf in cur.fetchall():
            print(f"  - {topic:<22}: {cnt:>4} rows (avg confidence: {avg_conf})")


def run_demo_search(conn):
    sample_query = "thunderstorm afternoon in Selangor or Kuala Lumpur"
    q_vec = format_pgvector(text_to_embedding(sample_query))
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT forecast_date, location_name, forecast_text, ai_topic,
                   ROUND((1 - (embedding <=> %s::vector))::numeric, 4) AS similarity
            FROM gold.weather_forecast_embeddings
            ORDER BY embedding <=> %s::vector
            LIMIT 5;
            """,
            (q_vec, q_vec),
        )
        print(f"\n=== Semantic Search Smoke Test: '{sample_query}' ===")
        for row in cur.fetchall():
            print(f"  {row[0]} | {row[1]} | {row[3]} | sim={row[4]} | {row[2]}")


def main():
    conn = get_connection()
    try:
        build_weather_alert_embeddings(conn)
        build_weather_forecast_embeddings(conn)
        conn.commit()
        run_demo_search(conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()