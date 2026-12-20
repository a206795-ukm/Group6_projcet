import os
import sys
from pathlib import Path
import pandas as pd
import psycopg2
from psycopg2 import errors
import streamlit as st
from dotenv import load_dotenv

# Auto-detect project root regardless of where this script sits
_cur = Path(__file__).resolve().parent
ROOT_DIR = next((p for p in [_cur, *_cur.parents] if (p / "src").is_dir()), Path.cwd())
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env")

st.set_page_config(
    page_title="Malaysia Environmental & Weather Intelligence Platform",
    page_icon="🌦️",
    layout="wide",
)

ROLE_CONFIG = {
    "bi_reader (Gold Read-Only — All States)": {
        "user": os.getenv("BI_READER_USER", "bi_reader"),
        "password": os.getenv("BI_READER_PASSWORD", "bi_reader_pw"),
        "desc": "Least-privilege BI role: SELECT on gold.* only; Silver & writes blocked.",
    },
    "state_analyst_selangor (RLS Restricted — Selangor Only)": {
        "user": os.getenv("STATE_ANALYST_USER", "state_analyst_selangor"),
        "password": os.getenv("STATE_ANALYST_PASSWORD", "selangor_pw"),
        "desc": "Row-Level Security role: restricted strictly to Selangor rows in state mart.",
    },
}


def get_conn(user: str, password: str):
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "localhost"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "env_platform"),
        user=user,
        password=password,
    )


def query_df(user: str, password: str, sql_text: str, params=None) -> pd.DataFrame:
    conn = get_conn(user, password)
    try:
        with conn.cursor() as cur:
            cur.execute(sql_text, params)
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
        return pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()


@st.cache_resource(show_spinner="Loading multilingual pre-trained AI model...")
def load_embedder():
    from src.vector.build_embeddings import text_to_embedding, format_pgvector
    return text_to_embedding, format_pgvector


# --- Sidebar: Active Database Role & Governance Context ---
st.sidebar.title("Access Control (RBAC & RLS)")
selected_role_label = st.sidebar.selectbox("Database Connection Role", list(ROLE_CONFIG.keys()))
role_cfg = ROLE_CONFIG[selected_role_label]
db_user, db_pw = role_cfg["user"], role_cfg["password"]

st.sidebar.info(f"**Active PostgreSQL Role:** `{db_user}`\n\n{role_cfg['desc']}")
st.sidebar.markdown("---")
st.sidebar.caption(
    "Data Sources: Malaysia Air Pollution Monthly (DOSM/OpenDOSM) + "
    "MET Malaysia Weather Warnings & 3,080 Forecasts + Anonymized People Pack (PDPA 2010)."
)

# --- Main Header ---
st.title("Malaysia Environmental Monitoring & Weather Alert Platform")
st.caption(
    "Medallion Lakehouse (MinIO + PostgreSQL 16 + dbt Data Contracts + pgvector Multilingual AI + Airflow)"
)

tab1, tab2, tab3, tab4 = st.tabs([
    "1. State Risk & Engagement",
    "2. Air Pollution Trends (Source 1)",
    "3. Multilingual AI Search (Source 2)",
    "4. RBAC / RLS & PDPA Proof",
])

# ==============================================================================
# TAB 1: State Risk & Citizen Engagement (Demonstrates RLS dynamically)
# ==============================================================================
with tab1:
    st.subheader("State-Level Environmental Risk & Citizen Engagement")
    try:
        df_state = query_df(db_user, db_pw, "SELECT * FROM gold.mart_state_risk_engagement ORDER BY 1;")
        if df_state.empty:
            st.warning("No rows visible for the current role.")
        else:
            if db_user == os.getenv("STATE_ANALYST_USER", "state_analyst_selangor"):
                st.success(
                    f"PostgreSQL RLS Active: `{db_user}` can ONLY view **{len(df_state)}** row(s) "
                    f"(`{df_state.iloc[0].to_dict().get('state', 'Selangor')}`)."
                )

            cols = list(df_state.columns)
            state_col = next((c for c in cols if "state" in c.lower()), cols[0])
            num_cols = df_state.select_dtypes(include="number").columns.tolist()

            # Dynamic KPI row (up to 4 cards)
            kpi_cols = st.columns(min(4, 1 + len(num_cols)))
            kpi_cols[0].metric("Visible States", f"{df_state[state_col].nunique():,}")
            for i, nc in enumerate(num_cols[:3], start=1):
                total_val = df_state[nc].sum()
                fmt = f"{total_val:,.2f}" if "amount" in nc.lower() or "avg" in nc.lower() else f"{int(round(total_val)):,}"
                kpi_cols[i].metric(nc.replace("_", " ").title(), fmt)

            if num_cols:
                chart_metric = st.selectbox(
                    "Select Metric to Visualize by State",
                    num_cols,
                    format_func=lambda x: x.replace("_", " ").title(),
                )
                chart_df = df_state[[state_col, chart_metric]].set_index(state_col).sort_values(chart_metric, ascending=False)
                st.bar_chart(chart_df)

            st.dataframe(df_state, use_container_width=True, hide_index=True)
    except errors.InsufficientPrivilege as e:
        st.error(f"Access Denied by PostgreSQL RBAC for role `{db_user}`: {e}")
    except Exception as e:
        st.error(f"Query failed: {e}")

# ==============================================================================
# TAB 2: National Air Pollution Monthly Trends (Source 1)
# ==============================================================================
with tab2:
    st.subheader("National Monthly Air Pollutant Concentration Trends")
    try:
        import altair as alt

        df_air = query_df(
            db_user,
            db_pw,
            """
            SELECT date, year, month, pollutant, concentration
            FROM gold.fct_air_pollution_monthly
            ORDER BY date, pollutant;
            """,
        )
        if df_air.empty:
            st.warning("gold.fct_air_pollution_monthly is empty.")
        else:
            df_air["date"] = pd.to_datetime(df_air["date"], errors="coerce")
            df_air["concentration"] = pd.to_numeric(df_air["concentration"], errors="coerce")
            df_air = df_air.dropna(subset=["date", "pollutant", "concentration"]).sort_values("date")

            pollutants = sorted(df_air["pollutant"].unique().tolist())
            selected_polls = st.multiselect("Filter Pollutants", pollutants, default=pollutants)
            filtered_air = df_air[df_air["pollutant"].isin(selected_polls)].copy()

            c1, c2, c3 = st.columns(3)
            c1.metric("Monthly Records", f"{len(filtered_air):,}")
            c2.metric("Pollutants Tracked", f"{filtered_air['pollutant'].nunique()}")
            if not filtered_air.empty:
                span = f"{filtered_air['date'].min().strftime('%Y-%m')} to {filtered_air['date'].max().strftime('%Y-%m')}"
            else:
                span = "N/A"
            c3.metric("Time Coverage", span)

            if not filtered_air.empty:
                view_mode = st.radio(
                    "Chart Layout",
                    [
                        "Separate Charts per Pollutant (Independent Y-Axis)",
                        "Combined Chart (Shared Y-Axis)",
                    ],
                    horizontal=True,
                )

                if view_mode.startswith("Separate"):
                    cols_grid = st.columns(2)
                    for idx, poll in enumerate(selected_polls):
                        sub = filtered_air[filtered_air["pollutant"] == poll].sort_values("date")
                        chart = (
                            alt.Chart(sub)
                            .mark_line(point=True)
                            .encode(
                                x=alt.X("date:T", title="Month"),
                                y=alt.Y("concentration:Q", title="Concentration", scale=alt.Scale(zero=False)),
                                tooltip=[
                                    alt.Tooltip("date:T", title="Month", format="%Y-%m"),
                                    alt.Tooltip("concentration:Q", title=poll, format=".4f"),
                                ],
                            )
                            .properties(title=f"{poll} Monthly Trend", height=220)
                        )
                        with cols_grid[idx % 2]:
                            st.altair_chart(chart, use_container_width=True)
                else:
                    chart = (
                        alt.Chart(filtered_air)
                        .mark_line(point=True)
                        .encode(
                            x=alt.X("date:T", title="Month"),
                            y=alt.Y("concentration:Q", title="Concentration"),
                            color=alt.Color("pollutant:N", title="Pollutant"),
                            tooltip=[
                                alt.Tooltip("date:T", title="Month", format="%Y-%m"),
                                alt.Tooltip("pollutant:N", title="Pollutant"),
                                alt.Tooltip("concentration:Q", title="Concentration", format=".4f"),
                            ],
                        )
                        .properties(height=360)
                    )
                    st.altair_chart(chart, use_container_width=True)

                summary_air = (
                    filtered_air.groupby("pollutant")["concentration"]
                    .agg(records="count", min_val="min", avg_val="mean", max_val="max")
                    .round(4)
                    .reset_index()
                )
                st.markdown("**Pollutant Summary Statistics**")
                st.dataframe(summary_air, use_container_width=True, hide_index=True)
    except errors.InsufficientPrivilege:
        st.warning(
            f"Access Blocked as Expected: Role `{db_user}` does not have permission to read "
            "`gold.fct_air_pollution_monthly`. Switch to `bi_reader` in the sidebar to view national air quality."
        )
    except Exception as e:
        st.error(f"Error loading air pollution data: {e}")

# ==============================================================================
# TAB 3: Pre-trained Multilingual AI Semantic Search & Topic Breakdown (Source 2)
# ==============================================================================
with tab3:
    st.subheader("Multilingual AI Weather Forecast Search & Topic Classification")
    st.caption(
        "Powered by `paraphrase-multilingual-MiniLM-L12-v2` (384-dim embeddings + pgvector HNSW cosine index). "
        "Search in English or Bahasa Melayu."
    )
    try:
        # 1. Topic distribution overview across all 3,080 forecasts
        df_topics = query_df(
            db_user,
            db_pw,
            """
            SELECT ai_topic, COUNT(*) AS forecast_count,
                   ROUND(AVG(topic_confidence)::numeric, 4) AS avg_confidence
            FROM gold.weather_forecast_embeddings
            GROUP BY ai_topic
            ORDER BY forecast_count DESC;
            """,
        )

        col_left, col_right = st.columns([2, 1])
        with col_left:
            st.markdown("**AI Zero-Shot Topic Distribution (3,080 Forecasts)**")
            st.bar_chart(df_topics.set_index("ai_topic")["forecast_count"])
        with col_right:
            st.markdown("**Topic Breakdown**")
            st.dataframe(df_topics, use_container_width=True, hide_index=True)

        st.markdown("---")

        # 2. Live Semantic Search against pgvector
        col_q, col_k, col_t = st.columns([3, 1, 1.5])
        query_text = col_q.text_input(
            "Semantic Search Query (EN / BM)",
            value="thunderstorm afternoon in Selangor or Kuala Lumpur",
            placeholder="e.g., hujan lebat malam di Sabah / clear sunny weather Penang",
        )
        top_k = col_k.slider("Top-K Results", min_value=5, max_value=25, value=10)
        topic_options = ["All Topics"] + df_topics["ai_topic"].tolist()
        selected_topic = col_t.selectbox("Filter AI Topic", topic_options)

        if query_text.strip():
            embed_fn, fmt_vec = load_embedder()
            q_vec = fmt_vec(embed_fn(query_text.strip()))

            if selected_topic == "All Topics":
                sql_search = """
                    SELECT
                        forecast_date,
                        location_name,
                        ai_topic,
                        ROUND((1 - (embedding <=> %s::vector))::numeric, 4) AS similarity,
                        summary_forecast,
                        summary_when,
                        min_temp,
                        max_temp
                    FROM gold.weather_forecast_embeddings
                    ORDER BY embedding <=> %s::vector
                    LIMIT %s;
                """
                params = (q_vec, q_vec, top_k)
            else:
                sql_search = """
                    SELECT
                        forecast_date,
                        location_name,
                        ai_topic,
                        ROUND((1 - (embedding <=> %s::vector))::numeric, 4) AS similarity,
                        summary_forecast,
                        summary_when,
                        min_temp,
                        max_temp
                    FROM gold.weather_forecast_embeddings
                    WHERE ai_topic = %s
                    ORDER BY embedding <=> %s::vector
                    LIMIT %s;
                """
                params = (q_vec, selected_topic, q_vec, top_k)

            df_hits = query_df(db_user, db_pw, sql_search, params)
            st.markdown(f"**Top {len(df_hits)} Semantically Similar Weather Forecasts**")
            st.dataframe(df_hits, use_container_width=True, hide_index=True)

        # 3. Official Weather Alerts
        with st.expander("View Active Official Weather Warnings (gold.weather_alert_embeddings)"):
            df_alerts = query_df(
                db_user,
                db_pw,
                """
                SELECT warning_title_en, heading_en, ai_topic, topic_confidence, text_en
                FROM gold.weather_alert_embeddings;
                """,
            )
            st.dataframe(df_alerts, use_container_width=True, hide_index=True)

    except errors.InsufficientPrivilege:
        st.warning(
            f"Access Blocked as Expected: Role `{db_user}` does not have permission to read "
            "`gold.weather_forecast_embeddings`. Switch to `bi_reader` in the sidebar to run AI search."
        )
    except Exception as e:
        st.error(f"Semantic search failed: {e}")

# ==============================================================================
# TAB 4: Live Governance, PDPA & Least-Privilege Verification
# ==============================================================================
with tab4:
    st.subheader("Live Security & Privacy Enforcement Proof (PDPA 2010 + RBAC)")
    st.markdown(
        f"Current dashboard session is authenticated as PostgreSQL role **`{db_user}`**. "
        "Click the buttons below to verify in real time that unauthorized Silver-layer reads "
        "and Gold-layer writes are rejected by the database engine."
    )

    c_test1, c_test2 = st.columns(2)
    with c_test1:
        if st.button("Test 1: Attempt to Read `silver.people_anonymized`", use_container_width=True):
            try:
                query_df(db_user, db_pw, "SELECT * FROM silver.people_anonymized LIMIT 1;")
                st.error("SECURITY FAILURE: Silver layer was accessible!")
            except errors.InsufficientPrivilege as e:
                st.success(f"BLOCKED AS EXPECTED (PostgreSQL InsufficientPrivilege):\n\n`{str(e).strip()}`")

    with c_test2:
        if st.button("Test 2: Attempt `DELETE` on `gold.fct_weather_alerts`", use_container_width=True):
            conn = get_conn(db_user, db_pw)
            try:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM gold.fct_weather_alerts;")
                conn.rollback()
                st.error("SECURITY FAILURE: Write/Delete was allowed!")
            except errors.InsufficientPrivilege as e:
                conn.rollback()
                st.success(f"BLOCKED AS EXPECTED (Read-Only Enforced):\n\n`{str(e).strip()}`")
            finally:
                conn.close()
    