# Malaysia Environmental Monitoring & Weather Alert Analytics Platform

**TTTC3213 Data Engineering — Group 6 Project**  
**Repository:** https://github.com/a206795-ukm/Group6_projcet *(Private repository — add lecturer and tutor as collaborators)*

---

## 1. Overview & Business Question

This platform is built for a hypothetical **Malaysian Environmental Monitoring and Public Awareness Unit**. Because historical air pollution data and live weather forecasts cover different time periods, they are stored and analysed separately inside one medallion lakehouse pipeline.

**Business Question:**  
> How can the unit monitor long-term air pollution trends and group current weather forecasts and warnings into useful categories for environmental reporting and public awareness?

**Target Users & Decisions:**
- **Environmental analysts** monitor monthly pollutant trends (`PM2.5`, `PM10`, `CO`, `NO2`, `SO2`, `O3`) and data completeness when preparing reports.
- **Public information officers** review active official warnings and AI-categorised weather forecasts to prepare timely public updates.

---

## 2. Pipeline Architecture

```mermaid
flowchart LR
    S1["Source 1: data.gov.my\nAir Pollution (CSV/JSON)"] --> B["Bronze Layer\nMinIO + data/lake/bronze"]
    S2["Source 2: api.data.gov.my\nForecast & Warning APIs"] --> B
    PP["People Pack\n(PDPA 2010 Synthetic)"] --> B
    B --> S["Silver Layer\nCleaning, Hashing & Redaction"]
    S --> Q["Quarantine\n(40 negative, 72 orphans)"]
    S --> G["Quality Gate\nvalidate_silver.py"]
    G --> PG["PostgreSQL 16 + pgvector\n(Silver Tables)"]
    PG --> DBT["Gold Star Schema (dbt)\n4 Models · 14 Tests · Data Contract"]
    PG --> AI["AI Enrichment (Batch)\nMiniLM-L12-v2 · 384-dim HNSW"]
    DBT --> SEC["RBAC & RLS\nbi_reader · state_analyst_selangor"]
    AI --> SEC
    SEC --> APP["Streamlit Dashboard\n(Read-Only via bi_reader)"]
    AF["Apache Airflow DAG\nmalaysia_env_data_platform_dag\nDaily 02:00 · retries=2"] -. Orchestrates .-> B
    AF -. Orchestrates .-> S
    AF -. Orchestrates .-> DBT
    AF -. Orchestrates .-> AI
    AF -. Orchestrates .-> SEC
```

---

## 3. Data Sources & Licences

| Source | Format | Latest Raw Volume | Period / Scope | Licence / Terms |
| :--- | :--- | :--- | :--- | :--- |
| [Monthly Air Pollution (`data.gov.my`)](https://data.gov.my/data-catalogue/air_pollution) | CSV / JSON | 576 rows | 2017-01 to 2024-12 (6 pollutants) | [CC BY 4.0](https://data.gov.my/data-catalogue/air_pollution) |
| [Weather Forecast API (`api.data.gov.my/weather/forecast`)](https://api.data.gov.my/weather/forecast) | JSON (REST API) | 3,080 records (~1.2 MB) | 7-day forecast, Bahasa Melayu text (AI source) | [CC BY 4.0](https://developer.data.gov.my/realtime-api/weather) |
| [Weather Warning API (`api.data.gov.my/weather/warning`)](https://api.data.gov.my/weather/warning) | JSON (REST API) | 5 records (~8.9 KB) | Active warnings (EN / BM text) | [CC BY 4.0](https://developer.data.gov.my/realtime-api/weather) |
| Course People Pack (`data/raw/people_pack/`) | CSV | 638 people / 4,000 interactions | Synthetic personal data for PDPA 2010 & RLS | Course-provided dataset |

*Note: All public datasets are collected without logins. Personal identifiers in the People Pack are hashed/redacted under PDPA 2010 before entering the warehouse.*

---

## 4. Key Repository Structure

```text
Group6_projcet/
├── dags/
│   └── env_platform_dag.py          # Scheduled Airflow DAG (8 tasks, daily 02:00, retries=2)
├── data/
│   ├── raw/people_pack/             # Course-provided people.csv & interactions.csv
│   └── lake/
│       ├── bronze/                  # Untouched raw CSV & timestamped JSON snapshots
│       ├── silver/                  # Cleaned & PDPA-anonymised Parquet files
│       └── quarantine/              # Isolated bad records (orphans & negative amounts)
├── dbt_env/
│   └── models/
│       ├── sources.yml              # Silver schema source declarations
│       └── gold/
│           ├── dim_people.sql
│           ├── fct_air_pollution_monthly.sql
│           ├── fct_weather_alerts.sql
│           ├── mart_state_risk_engagement.sql
│           └── schema.yml           # 14 dbt data tests + Data Contract
├── evaluation/
│   └── ai_eval_50.csv               # 50 hand-labelled weather forecast texts for blind eval
├── src/
│   ├── silver/validate_silver.py    # Pipeline-halting Silver quality gates
│   ├── vector/evaluate_ai.py        # AI topic tagging accuracy & confusion matrix scorer
│   ├── security/setup_rbac.py       # Least-privilege RBAC, RLS policies & 6 security tests
│   └── app/streamlit_app.py         # 4-tab Streamlit dashboard (connects as bi_reader)
└── README.md
```

---

## 5. Run in a Fresh GitHub Codespace (Step-by-Step)

This project uses two isolated Python environments when running Airflow alongside the main stack:
- **Main environment** (`.venv` or workspace default): Pandas, `psycopg2`, `dbt`, `pgvector`/AI scripts, Streamlit
- **Airflow environment** (`.venv_airflow`): Apache Airflow webserver & scheduler

### Step 1 — Start Docker Services

```bash
docker compose up -d
docker ps --format "table {{.Names}}\t{{.Ports}}\t{{.Status}}"
```

Confirm these 3 containers are running: `env_postgres` (PostgreSQL 16 + pgvector), `env_objectstore` (MinIO), and `env_adminer`.

### Step 2 — Run the End-to-End Airflow Pipeline

Activate the Airflow virtual environment (if present), configure Codespaces proxy settings, initialise Airflow, and start the Web UI:

```bash
[ -f .venv_airflow/bin/activate ] && source .venv_airflow/bin/activate

export AIRFLOW_HOME="$(pwd)/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$(pwd)/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__WEBSERVER__SECRET_KEY="group6_airflow_secret_key"
export AIRFLOW__WEBSERVER__ENABLE_PROXY_FIX=True
export AIRFLOW__WEBSERVER__COOKIE_SECURE=True
export AIRFLOW__WEBSERVER__COOKIE_SAMESITE=None

airflow db migrate
airflow users create \
  --username group6 \
  --firstname Group6 \
  --lastname Admin \
  --role Admin \
  --email group6@ukm.edu.my \
  --password group6 || true

airflow standalone
```

1. Open the **PORTS** tab in VS Code, find port **`8080`**, and click the **globe icon** (*Open in Browser*) to launch in a standalone browser window (do **not** use the VS Code embedded preview).
2. Log in with username **`group6`** and password **`group6`**.
3. Unpause **`malaysia_env_data_platform_dag`** (toggle ON) and click **▶ Trigger DAG**.
4. Wait ~1–2 minutes until all **8 tasks** turn green (`success`):
   1. `ingest_bronze_sources`
   2. `clean_silver_weather_and_air`
   3. `clean_silver_people_pdpa`
   4. `validate_silver_quality_gate`
   5. `load_silver_to_postgres`
   6. `dbt_build_gold_models`
   7. `build_ai_vector_embeddings`
   8. `enforce_rbac_and_rls`

Keep this terminal running while using Airflow, or press `Ctrl + C` when finished.

**Airflow Configuration (`dags/env_platform_dag.py`):**
- `dag_id`: `malaysia_env_data_platform_dag`
- `schedule`: `0 2 * * *` (daily at 02:00)
- `catchup`: `False`
- `retries`: `2`
- `retry_delay`: `timedelta(minutes=2)`

### Step 3 — Verify Each Stage (Main Environment)

Open a **new terminal** (or run `deactivate` if `(.venv_airflow)` is active), then activate the main environment:

```bash
[ -f .venv/bin/activate ] && source .venv/bin/activate

# 1) Silver quality gates (PDPA hash, FK integrity, free-text redaction, ranges)
python3 src/silver/validate_silver.py

# 2) AI topic tagging manual blind evaluation (50 hand-labelled samples)
python3 src/vector/evaluate_ai.py --score

# 3) RBAC & Row-Level Security enforcement tests (6/6 assertions)
python3 src/security/setup_rbac.py
```

To run `dbt build` standalone after `setup_rbac.py` has already created views in `gold`, drop dependent `gold` views first, rebuild, and immediately restore RBAC/RLS views:

```bash
# Drop dependent gold views before standalone dbt rebuild
PG_CID=$(docker ps --format '{{.ID}} {{.Image}} {{.Names}}' | grep -iE 'pgvector|postgres' | awk '{print $1}' | head -n 1)
docker exec "$PG_CID" sh -c '
  export PGPASSWORD="${POSTGRES_PASSWORD:-}"
  U="${POSTGRES_USER:-postgres}"
  for DB in $(psql -U "$U" -d postgres -tAc "SELECT datname FROM pg_database WHERE datistemplate = false;"); do
    for V in $(psql -U "$U" -d "$DB" -tAc "SELECT table_name FROM information_schema.views WHERE table_schema = '\''gold'\'';"); do
      psql -U "$U" -d "$DB" -c "DROP VIEW IF EXISTS gold.\"$V\" CASCADE;"
    done
  done
'

# Rebuild 4 Gold models + run 14 data tests (Data Contract enforced)
cd dbt_env && dbt build && cd ..

# Restore security views, RBAC permissions, and RLS policies
python3 src/security/setup_rbac.py
```

### Step 4 — Launch the Streamlit Dashboard

```bash
streamlit run src/app/streamlit_app.py
```

Open port **`8501`** from the **PORTS** tab in your browser. The dashboard connects exclusively as the read-only PostgreSQL role **`bi_reader`** and provides 4 tabs:
1. **State Risk & Engagement** — State-level KPIs (13 states, 616 citizens, 3,888 interactions, RM 124,141.83) and active warnings summary.
2. **Air Pollution Trends (Source 1)** — Monthly trends for 6 pollutants (542 records, 2017-01 to 2024-12) with independent or shared Y-axis charts.
3. **Multilingual AI Search (Source 2)** — Zero-shot topic distribution across 3,080 forecasts, EN/BM semantic search (Top-K & topic filter), and active warnings (`gold.weather_alert_embeddings`).
4. **RBAC / RLS & PDPA Proof** — Interactive buttons proving `bi_reader` is blocked from reading `silver.people_anonymized` and running `DELETE` on `gold.fct_weather_alerts`.

---

## 6. Verified Platform Results

### Data Quality & Medallion Row Counts

| Layer / File | Rows | Nulls | Notes |
| :--- | ---: | ---: | :--- |
| `bronze/air_pollution.csv` & JSON | 576 | — | Raw monthly data (2017-01 to 2024-12) |
| `silver/air_pollution_clean.parquet` | 542 | 0 | Cleaned: CO (82), PM2.5 (84), NO2/O3/PM10/SO2 (94 each) |
| `bronze/people.csv` | 638 | — | Raw People Pack with PII (`full_name`, `email`, `phone`, `mykad`) |
| `silver/people_anonymized.parquet` | 616 | 0 | Pseudonymised to `person_hash`, deduplicated |
| `bronze/interactions.csv` | 4,000 | — | Raw interaction records |
| `silver/interactions_clean.parquet` | 3,888 | 0 | FK verified, free-text PII redacted |
| `quarantine/interactions_negative_amount.parquet` | 40 | 0 | Isolated invalid negative `amount_myr` |
| `quarantine/interactions_orphans.parquet` | 72 | 36 | Isolated orphan FK records (`3888 + 40 + 72 = 4000`) |
| `silver/weather_forecast.parquet` | 3,080 | 0 | Ready for batch AI embedding |
| `silver/weather_warning.parquet` | 5 | 2 | Bilingual active warnings |

### Gold Star Schema & dbt Tests (`PASS=18 WARN=0 ERROR=0`)

| Model | Role | Key / Grain | Tests & Extensions |
| :--- | :--- | :--- | :--- |
| `gold.dim_people` | Dimension | 1 row per `person_hash` | `unique` & `not_null` (`person_hash`), `not_null` (`state`) |
| `gold.fct_air_pollution_monthly` | Fact | 1 row per `date` + `pollutant` | **dbt Data Contract enforced**, `unique` & `not_null` (`pollution_key`), `not_null` (`date`, `year`, `month`, `pollutant`, `concentration`) |
| `gold.fct_weather_alerts` | Fact | 1 row per `warning_key` | `unique` & `not_null` (`warning_key`) |
| `gold.mart_state_risk_engagement` | Analytics Mart | 1 row per `state` (13 states) | `unique` & `not_null` (`state`) |

### AI Enrichment & Blind Human Evaluation

- **Model:** `paraphrase-multilingual-MiniLM-L12-v2` (384-dim embeddings stored in PostgreSQL `pgvector` with HNSW cosine index)
- **Zero-shot Topic Distribution (3,080 forecasts):** `Thunderstorm Risk` (2,303, avg conf `0.3541`), `Rain / Showers` (542, avg conf `0.6772`), `Clear / No Rain` (235, avg conf `0.6599`)
- **Manual Evaluation (`evaluation/ai_eval_50.csv`):** **47 / 50 exact matches (`94.00%` accuracy)**
  - `Clear / No Rain`: 3 / 3 matched
  - `Rain / Showers`: 4 / 4 matched
  - `Thunderstorm Risk`: 40 / 43 matched (3 mismatches: `eval_id` 4 & 17 misclassified as `Rain / Showers` at confidence `0.4522`; `eval_id` 44 containing `kawasan pantai` misclassified as `Haze / Marine / Wind` at confidence `0.5017`)

### Access Control & Extensions

Two optional extensions are implemented and tested:
1. **dbt Data Contract** enforced on `gold.fct_air_pollution_monthly`.
2. **PostgreSQL Row-Level Security (RLS)** via `state_analyst_selangor`.

Automated security verification (`python3 src/security/setup_rbac.py`): **6 / 6 PASS**
- `[PASS 1/6]` `bi_reader` CAN read `gold.mart_state_risk_engagement` (13 states)
- `[PASS 2/6]` `bi_reader` CAN read gold facts & vectors (`air_pollution=542`, `forecast_vectors=3080`)
- `[PASS 3/6]` `bi_reader` BLOCKED from `silver.people_anonymized` (`InsufficientPrivilege`)
- `[PASS 4/6]` `bi_reader` BLOCKED from `DELETE` on `gold.fct_weather_alerts` (read-only enforced)
- `[PASS 5/6]` `state_analyst_selangor` RLS verified — visible rows restricted to `['Selangor']`
- `[PASS 6/6]` `state_analyst_selangor` BLOCKED from `silver.interactions_clean` (`InsufficientPrivilege`)

---

## 7. Troubleshooting (Codespaces)

| Issue | Cause | Fix |
| :--- | :--- | :--- |
| Airflow login shows `Bad Request: The referrer does not match the host.` (or CSRF error) | Codespaces HTTPS port forwarding blocks cookies / mismatches host | Export `AIRFLOW__WEBSERVER__SECRET_KEY`, `ENABLE_PROXY_FIX=True`, `COOKIE_SECURE=True`, and `COOKIE_SAMESITE=None` (Step 2), restart Airflow, open port `8080` in a standalone browser (or Incognito) with `Ctrl+Shift+R`. |
| `ModuleNotFoundError: No module named 'pandas'` or `'psycopg2'` | Running main scripts while `(.venv_airflow)` is active | Run `deactivate` first, then activate `.venv` (`source .venv/bin/activate`) before running `validate_silver.py`, `setup_rbac.py`, `evaluate_ai.py`, or `streamlit`. Do **not** delete `.venv_airflow`. |
| Standalone `dbt build` fails with dependency errors on `gold` views | `setup_rbac.py` created dependent security views on `gold` tables | Drop `gold` views first, run `cd dbt_env && dbt build && cd ..`, then run `python3 src/security/setup_rbac.py` (Step 3). |

---

## 8. Group Members & Responsibilities

| Name | Matric No. | Primary Responsibilities |
| :--- | :--- | :--- |
| **LI ZEHAO** | A207409 | Data collection, Bronze storage, profiling, and Silver cleaning |
| **WU ZHUXI** | A207359 | PostgreSQL, Gold star schema, dbt tests/contracts, and RBAC/RLS access control |
| **LYU HAOWEN** | A206795 | AI embeddings, pgvector, weather topic tagging, and 50-sample evaluation |
| **HAN HAOZHENG** | A207411 | Airflow DAG orchestration, Streamlit dashboard, and Codespaces integration |

*All members contribute to testing, documentation, the final report, and the presentation, with individual commits from each member's GitHub account.*

---

## 9. Attribution & AI Tool Statement

- Data provided by the Government of Malaysia open data portal (`data.gov.my`) and MET Malaysia under CC BY 4.0.
- Embedding model: `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`.