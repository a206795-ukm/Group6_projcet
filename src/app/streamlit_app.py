import os
import sys
from pathlib import Path
import pandas as pd
import psycopg2
import streamlit as st
from dotenv import load_dotenv

# Ensure project root is importable when running via `streamlit run`
ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.vector.build_embeddings import format_pgvector, text_to_embedding

load_dotenv(ROOT_DIR / ".env")

st.set_page_config(
    page_title="Malaysia Environmental & Weather Alert Platform",
    page_icon="🌦️",
    layout="wide",
)


def get_connection():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "localhost"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "env_platform"),
        user=os.getenv("PG_USER", "de_admin"),
        password=os.getenv("PG_PASSWORD", "de_password"),
    )


def fetch_df(sql: str, params: tuple | None = None) -> pd.DataFrame:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
            cols = [desc[0] for desc in cur.description]
        return pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()


@st.cache_data(ttl=60)
def load_gold_tables():
    mart_df = fetch_df("SELECT * FROM gold.mart_state_risk_engagement;")
    alerts_df = fetch_df("""
        SELECT
            warning_key,
            issued_at,
            valid_from,
            valid_to,
            warning_title_en,
            heading_en,
            text_en,
            instruction_en,
            warning_title_bm,
            heading_bm,
            text_bm,
            instruction_bm
        FROM gold.fct_weather_alerts
        ORDER BY issued_at DESC NULLS LAST;
    """)
    people_sample_df = fetch_df("""
        SELECT person_hash, state, district, signup_date, tenure_days
        FROM gold.dim_people
        LIMIT 15;
    """)
    return mart_df, alerts_df, people_sample_df


st.title("🌦️ Malaysia Environmental Monitoring & Weather Alert Platform")
st.caption("TTTC3213 Data Engineering Pipeline | Medallion Lakehouse + dbt Gold + pgvector + PDPA 2010")

with st.sidebar:
    st.header("Controls & Filters")
    if st.button("🔄 Refresh Warehouse Data"):
        st.cache_data.clear()
        st.rerun()

try:
    mart_df, alerts_df, people_sample_df = load_gold_tables()
except Exception as exc:
    st.error(f"Database connection failed: {exc}")
    st.info("Ensure Docker containers are running (`docker compose up -d`) and Gold tables exist.")
    st.stop()

all_states = sorted(mart_df["state"].dropna().unique().tolist())
with st.sidebar:
    selected_states = st.multiselect(
        "Filter by Malaysian State",
        options=all_states,
        default=all_states,
    )
    lang_choice = st.radio("Alert Language", options=["English (EN)", "Bahasa Melayu (BM)"])

filtered_mart = mart_df[mart_df["state"].isin(selected_states)] if selected_states else mart_df

# Top KPI Metrics
k1, k2, k3, k4 = st.columns(4)
k1.metric("Anonymized Citizens", f"{int(filtered_mart['total_citizens'].sum()):,}")
k2.metric("Total Interactions", f"{int(filtered_mart['total_interactions'].sum()):,}")
k3.metric("Engagement Value (MYR)", f"RM {filtered_mart['total_amount_myr'].sum():,.2f}")
k4.metric("Active Weather Warnings", f"{len(alerts_df)}")

st.divider()

tab1, tab2, tab3, tab4 = st.tabs([
    "📊 State Risk & Engagement",
    "⚠️ Active Weather Alerts",
    "🔎 Semantic Alert Search (pgvector)",
    "🛡️ PDPA 2010 Governance Audit",
])

with tab1:
    st.subheader("State-Level Citizen Engagement vs. Meteorological Risk")
    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Total Interactions by State**")
        chart_interactions = filtered_mart.set_index("state")[["total_interactions"]]
        st.bar_chart(chart_interactions)
    with c2:
        st.markdown("**Total Engagement Amount (MYR) by State**")
        chart_amount = filtered_mart.set_index("state")[["total_amount_myr"]]
        st.bar_chart(chart_amount)

    st.markdown("**Gold Mart Table (`gold.mart_state_risk_engagement`)**")
    st.dataframe(filtered_mart, use_container_width=True, hide_index=True)

with tab2:
    st.subheader("Official MET Malaysia Warnings (`gold.fct_weather_alerts`)")
    if alerts_df.empty:
        st.info("No active weather warnings found.")
    else:
        for _, row in alerts_df.iterrows():
            title = row["warning_title_en"] if "English" in lang_choice else row["warning_title_bm"]
            heading = row["heading_en"] if "English" in lang_choice else row["heading_bm"]
            body = row["text_en"] if "English" in lang_choice else row["text_bm"]
            instruction = row["instruction_en"] if "English" in lang_choice else row["instruction_bm"]

            with st.container(border=True):
                st.markdown(f"### {title or 'Weather Advisory'}")
                if heading:
                    st.markdown(f"**{heading}**")
                st.write(body)
                if instruction:
                    st.warning(f"**Instruction:** {instruction}")
                st.caption(
                    f"Issued: {row['issued_at']} | Valid From: {row['valid_from']} | Valid To: {row['valid_to']}"
                )

with tab3:
    st.subheader("Natural Language Alert Search via PostgreSQL `pgvector`")
    st.markdown("Query bilingual warnings (English & Bahasa Melayu) using 384-dim cosine similarity.")

    preset = st.selectbox(
        "Quick Example Queries",
        options=[
            "heavy rain thunderstorm strong wind flood warning",
            "hujan lebat ribut petir angin kencang",
            "rough seas strong winds shipping navigation",
            "Custom query...",
        ],
    )
    query_text = (
        st.text_input("Enter search query:", value="heavy rain thunderstorm")
        if preset == "Custom query..."
        else preset
    )

    if query_text.strip():
        q_vec = format_pgvector(text_to_embedding(query_text))
        search_df = fetch_df(
            """
            SELECT
                warning_title_en AS "Title (EN)",
                heading_en AS "Heading",
                text_en AS "Details",
                ROUND((1 - (embedding <=> %s::vector))::numeric, 4) AS "Cosine Similarity"
            FROM gold.weather_alert_embeddings
            ORDER BY embedding <=> %s::vector
            LIMIT 5;
            """,
            (q_vec, q_vec),
        )
        st.dataframe(search_df, use_container_width=True, hide_index=True)

with tab4:
    st.subheader("PDPA 2010 Privacy & Schema Verification (`gold.dim_people`)")
    st.success(
        "Compliance Verified: Direct identifiers (`full_name`, `email`, `phone`, `mykad`) were purged in "
        "the Silver layer and replaced with salted SHA-256 `person_hash` keys."
    )
    st.dataframe(people_sample_df, use_container_width=True, hide_index=True)
    