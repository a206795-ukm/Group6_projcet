# Malaysia Environmental Monitoring & Weather Alert Analytics Platform

**TTTC3213 Data Engineering — Group 6 Project**  
**Repository:** https://github.com/a206795-ukm/Group6_projcet *(Private repository — add lecturer and tutor as collaborators)*

## 1. Overview & Business Question

This platform is built for a hypothetical **Malaysian Environmental Monitoring and Public Awareness Unit**. Because historical air pollution data and live weather forecasts cover different time periods, they are stored and analysed separately inside one medallion lakehouse pipeline to avoid false correlations.

**Business Question:**  
> How can the unit monitor long-term air pollution trends and group current weather forecasts and warnings into useful categories for environmental reporting and public awareness?

**Target Users & Decisions:**
- **Environmental analysts** monitor monthly pollutant trends (`PM2.5`, `PM10`, `CO`, `NO2`, `SO2`, `O3`) and data completeness when preparing official reports.
- **Public information officers** review active official warnings and AI-categorised weather forecasts to prepare timely public awareness updates.

## 2. Pipeline Architecture

```mermaid
flowchart LR
    S1["Source 1: data.gov.my\nAir Pollution (CSV/JSON)"] --> B["Bronze Layer\nMinIO + data/lake/bronze"]
    S2["Source 2: api.data.gov.my\nForecast & Warning APIs"] --> B
    PP["People Pack\n(PDPA 2010 Synthetic)"] --> B
    B --> SE["Silver: Air & Weather"]
    B --> SP["Silver: People PDPA\n(Hash, Redact & Quarantine)"]
    SE --> G["Quality Gate\nvalidate_silver.py"]
    SP --> G
    SP --> Q["Quarantine Parquet\n(40 negative, 72 orphans)"]
    G --> PG["PostgreSQL 16 + pgvector\n(Silver Tables)"]
    PG --> DBT["Gold Star Schema (dbt)\n4 Models · 14 Tests · Data Contract"]
    DBT --> AI["AI Enrichment (Batch)\nMiniLM-L12-v2 · 384-dim HNSW"]
    AI --> SEC["RBAC & RLS\nbi_reader · state_analyst_selangor"]
    SEC --> APP["Streamlit Dashboard\n(Read-Only via bi_reader)"]
    AF["Apache Airflow DAG\nmalaysia_env_data_platform_dag\nDaily 02:00 · retries=2"] -. Orchestrates .-> B
    AF -. Orchestrates .-> G
    AF -. Orchestrates .-> DBT
    AF -. Orchestrates .-> AI
    AF -. Orchestrates .-> SEC
```

## 3. Data Sources & Licences

| Source | Format | Latest Raw Volume | Period / Scope | Licence / Terms |
| :--- | :--- | :--- | :--- | :--- |
| [Monthly Air Pollution (`data.gov.my`)](https://data.gov.my/data-catalogue/air_pollution) | CSV / JSON | 576 rows | 2017-01 to 2024-12 (6 pollutants) | [CC BY 4.0](https://data.gov.my/data-catalogue/air_pollution) |
| [Weather Forecast API (`api.data.gov.my/weather/forecast`)](https://api.data.gov.my/weather/forecast) | JSON (REST API) | 3,080 records (~1.2 MB) | 7-day forecast, Bahasa Melayu text (AI source) | [CC BY 4.0](https://developer.data.gov.my/realtime-api/weather) |
| [Weather Warning API (`api.data.gov.my/weather/warning`)](https://api.data.gov.my/weather/warning) | JSON (REST API) | 5 records (~8.9 KB) | Active warnings (EN / BM text) | [CC BY 4.0](https://developer.data.gov.my/realtime-api/weather) |
| Course People Pack (`data/raw/people_pack/`) | CSV | 638 people / 4,000 interactions | Synthetic personal data for PDPA 2010 & RLS | UKM TTTC3213 Teaching Pack |

*All public datasets are collected without logins. Personal identifiers in the People Pack are hashed/redacted under PDPA 2010 before entering PostgreSQL. Never commit `.env` or `data/raw/people_pack/`.*

## 4. Actual Repository Structure

```text
Group6_projcet/
├── .devcontainer/
│   ├── devcontainer.json                  # Universal image, port forwarding (8080/8081/8082/8501)
│   └── setup.sh                           # Installs CPU PyTorch + requirements.txt; copies .env.example -> .env
├── dags/
│   └── env_platform_dag.py                # 8-task Airflow DAG (daily 02:00, retries=2, catchup=False)
├── data/
│   ├── raw/people_pack/                   # [GITIGNORED] Manual upload: people.csv, interactions.csv
│   └── lake/                              # [GITIGNORED] Starts empty; populated by running the DAG
│       ├── bronze/                        # Raw CSV & timestamped JSON snapshots
│       ├── silver/                        # 5 cleaned & PDPA-anonymised Parquet files
│       ├── quarantine/                    # Isolated bad records (negative amounts & orphan FKs)
│       └── gold/                          # Placeholder dir (Gold tables live in PostgreSQL schema `gold`)
├── dbt_env/
│   ├── dbt_project.yml                    # Project & profile: env_platform
│   ├── profiles.yml                       # Local dbt connection profile (run with --profiles-dir .)
│   └── models/
│       ├── sources.yml                    # Silver schema source declarations
│       └── gold/
│           ├── dim_people.sql
│           ├── fct_air_pollution_monthly.sql
│           ├── fct_weather_alerts.sql
│           ├── mart_state_risk_engagement.sql
│           └── schema.yml                 # 14 dbt data tests + Data Contract
├── evaluation/
│   └── ai_eval_50.csv                     # 50 hand-labelled Malay weather texts for blind evaluation
├── src/
│   ├── bronze/
│   │   ├── ingest_air_pollution.py        # Collects air pollution data
│   │   ├── ingest_bronze.py               # Collects forecast, warning & People Pack snapshots to Bronze/MinIO
│   │   └── profile_data.py                # Profiles raw Bronze datasets
│   ├── silver/
│   │   ├── clean_air_pollution.py         # Cleans air pollution -> Parquet
│   │   ├── clean_people.py                # PDPA hashing, PII redaction & quarantine -> Parquet
│   │   ├── clean_weather.py               # Flattens forecast & warning JSON -> Parquet
│   │   └── validate_silver.py             # Pipeline-halting quality & PDPA gate
│   ├── warehouse/
│   │   └── load_silver_to_pg.py           # Loads 5 Silver Parquet files into PostgreSQL
│   ├── vector/
│   │   ├── build_embeddings.py            # AI pipeline: MiniLM-L12-v2 -> pgvector HNSW + zero-shot topics
│   │   └── evaluate_ai.py                 # Evaluates predictions against evaluation/ai_eval_50.csv
│   ├── security/
│   │   └── setup_rbac.py                  # Applies RBAC/RLS views & policies + runs 6 isolation tests
│   └── app/
│       └── streamlit_app.py               # 4-tab read-only Streamlit dashboard (connects as bi_reader)
├── .env.example                           # Env variable template (copied to .env by setup.sh)
├── docker-compose.yml                     # env_postgres (pgvector:pg16), env_adminer, env_objectstore (MinIO)
├── requirements.txt                       # Main Python stack (installed into system Codespace Python)
└── README.md
```

*Note on empty directories:* Unused scaffolding directories such as `src/ai/`, `sql/`, `dashboard/`, and `dbt_project/` contain no code. All AI embedding, topic-tagging, and evaluation scripts live inside **`src/vector/`**.

## 5. Run in a Fresh GitHub Codespace (Step-by-Step)

### Python Environment Layout (Important)
This repository does **not** use a `.venv/` directory. It uses:
- **Main environment** (`/home/codespace/.python/current/bin/`): Automatically populated by `.devcontainer/setup.sh` with CPU PyTorch, `pandas`, `requests`, `boto3`, `python-dotenv`, `psycopg2-binary`, `sqlalchemy`, `pgvector`, `sentence-transformers`, `dbt-postgres`, `streamlit`, and `plotly`.
- **Airflow environment** (`.venv_airflow/`): **Not** created by `setup.sh` and intentionally excluded by `.gitignore`. Create it once in Step 3 below. Inside `dags/env_platform_dag.py`, `ENV_PREFIX` automatically switches every task back to `/home/codespace/.python/current/bin` and sources `.env`.

### Step 1 — Verify Auto-Setup & Upload Course People Pack

When the Codespace finishes running `postCreateCommand` (`bash .devcontainer/setup.sh`):
1. Confirm `.env` and `docker-compose.yml` exist (`.env` is copied automatically from `.env.example` — update `PII_SALT` if desired):
   ```bash
   cd /workspaces/Group6_projcet
   ls -la .env docker-compose.yml
   cat .env.example
   ```
   Required environment variable keys: `PG_HOST`, `PG_PORT`, `PG_USER`, `PG_PASSWORD`, `PG_DB`, `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_BUCKET`, `PII_SALT`.
2. Create the gitignored input and lake directories, then drag-and-drop the two course CSV files into `data/raw/people_pack/` in VS Code Explorer:
   ```bash
   mkdir -p data/raw/people_pack data/lake/bronze data/lake/silver data/lake/quarantine data/lake/gold
   ```
   Required files inside `data/raw/people_pack/`:
   - `people.csv`
   - `interactions.csv`

   Verify:
   ```bash
   ls -lh data/raw/people_pack/
   ```

*Why `data/lake/` starts empty:* `data/lake/` is excluded by `.gitignore`. Triggering the Airflow DAG in Step 4 generates all raw snapshots, cleaned Parquet files, and quarantine files from scratch.

### Step 2 — Start Docker Infrastructure

```bash
cd /workspaces/Group6_projcet
docker compose up -d
docker compose ps
```

Confirm all 3 containers are running:
- `env_postgres` (`pgvector/pgvector:pg16`, port `5432`)
- `env_adminer` (`adminer`, forwarded port `8081`)
- `env_objectstore` (`cgr.dev/chainguard/minio`, port `19000`)

### Step 3 — Create `.venv_airflow` (One-Time Setup in a Fresh Codespace)

`apache-airflow` is intentionally isolated from the main stack. Install **Airflow 2.10.5** (matching the verified environment on **Python 3.12.1**) using the official constraints file for your Python minor version:

```bash
cd /workspaces/Group6_projcet
python3 --version   # Verified on Python 3.12.1 (supports Python 3.10–3.12)
python3 -m venv .venv_airflow
source .venv_airflow/bin/activate
# Equivalent from any directory: source /workspaces/Group6_projcet/.venv_airflow/bin/activate
pip install --upgrade pip

AIRFLOW_VERSION=2.10.5
PYTHON_VERSION="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINT_URL="[https://raw.githubusercontent.com/apache/airflow/constraints-$](https://raw.githubusercontent.com/apache/airflow/constraints-$){AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
```

Verify installation:
```bash
which airflow && airflow version   # Expect: .venv_airflow/bin/airflow and 2.10.5
```

### Step 4 — Initialise & Run the 8-Task Airflow Pipeline

Keep `(.venv_airflow)` active (if opening a new shell later, run `source /workspaces/Group6_projcet/.venv_airflow/bin/activate`). Point `AIRFLOW_HOME` to `airflow_home/` and explicitly override `AIRFLOW__CORE__DAGS_FOLDER` to `dags/` (otherwise the generated `airflow_home/airflow.cfg` defaults to `airflow_home/dags`):

```bash
cd /workspaces/Group6_projcet
export AIRFLOW_HOME="$(pwd)/airflow_home"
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

1. Open the **PORTS** tab in VS Code, locate port **`8080`**, and click the **globe icon** (*Open in Browser*) to launch in a standalone browser window (do **not** use the VS Code embedded preview).
2. Log in with username **`group6`** and password **`group6`**. *(Note: `airflow standalone` also saves its own auto-generated admin password to `airflow_home/standalone_admin_password.txt`, while the `group6` Admin user created above remains valid.)*
3. Unpause **`malaysia_env_data_platform_dag`** (toggle ON) and click **▶ Trigger DAG**.
4. Wait ~1–2 minutes until all **8 tasks** turn green (`success`). Exact dependency graph:
   ```text
   ingest_bronze_sources
     ├── clean_silver_weather_and_air
     └── clean_silver_people_pdpa
           └── validate_silver_quality_gate
                 └── load_silver_to_postgres
                       └── dbt_build_gold_models
                             └── build_ai_vector_embeddings
                                   └── enforce_rbac_and_rls
   ```
   *(Note: `ingest_bronze_sources` runs all Python scripts in `src/bronze/`: `ingest_air_pollution.py`, `ingest_bronze.py`, and `profile_data.py`.)*

Keep this terminal running while using Airflow, or press `Ctrl + C` when finished.

**DAG Schedule & Resilience (`dags/env_platform_dag.py`):**
- `dag_id`: `malaysia_env_data_platform_dag`
- `schedule`: `0 2 * * *` (daily at 02:00)
- `catchup`: `False`
- `max_active_runs`: `1`
- `retries`: `2`, `retry_delay`: `timedelta(minutes=2)`

### Step 5 — Verify Outputs & Run Tests (Main Environment)

Open a **new terminal** (or run `deactivate` so `(.venv_airflow)` is **not** active):

```bash
cd /workspaces/Group6_projcet

# Confirm you are back on the default Codespace Python environment
which python3 dbt streamlit

# 0) Confirm lake files were generated by the DAG
ls -la data/lake/bronze/ data/lake/silver/ data/lake/quarantine/

# 1) Silver quality gates (PDPA hash, FK integrity, free-text redaction, ranges)
python3 src/silver/validate_silver.py

# 2) AI topic tagging manual blind evaluation (50 hand-labelled samples)
python3 src/vector/evaluate_ai.py --score

# 3) RBAC & Row-Level Security enforcement tests (6/6 assertions)
python3 src/security/setup_rbac.py
```

To run `dbt build` standalone after `setup_rbac.py` has already created dependent views in `gold`, drop those dependent `gold` views first, rebuild with `--profiles-dir .`, and immediately restore RBAC/RLS views:

```bash
cd /workspaces/Group6_projcet
set -a; [ -f .env ] && source .env; set +a

# 1) Drop dependent gold views
docker exec env_postgres sh -c '
  export PGPASSWORD="$POSTGRES_PASSWORD"
  for V in $(psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT table_name FROM information_schema.views WHERE table_schema = '\''gold'\'';"); do
    psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "DROP VIEW IF EXISTS gold.\"$V\" CASCADE;"
  done
'

# 2) Rebuild 4 Gold models + run 14 data tests (Data Contract enforced)
cd dbt_env && dbt build --profiles-dir . && cd ..

# 3) Restore security views, RBAC permissions, and RLS policies
python3 src/security/setup_rbac.py
```

### Step 6 — Launch the Streamlit Dashboard

From the main environment (not `(.venv_airflow)`):

```bash
cd /workspaces/Group6_projcet
streamlit run src/app/streamlit_app.py
```

Open port **`8501`** from the **PORTS** tab in your browser. The dashboard connects exclusively as the read-only PostgreSQL role **`bi_reader`** and provides 4 tabs:
1. **State Risk & Engagement** — State-level KPIs (13 states, 616 citizens, 3,888 interactions, RM 124,141.83) and active warnings summary.
2. **Air Pollution Trends (Source 1)** — Monthly trends for 6 pollutants (542 records, 2017-01 to 2024-12) with independent or shared Y-axis charts.
3. **Multilingual AI Search (Source 2)** — Zero-shot topic distribution across 3,080 forecasts, EN/BM semantic search (Top-K & topic filter), and active warnings (`gold.weather_alert_embeddings`).
4. **RBAC / RLS & PDPA Proof** — Interactive buttons proving `bi_reader` is blocked from reading `silver.people_anonymized` and executing `DELETE` on `gold.fct_weather_alerts`.

**Optional Forwarded Ports (`.devcontainer/devcontainer.json`):**
- `8080`: Apache Airflow Web UI
- `8081`: Adminer (PostgreSQL web viewer)
- `8082`: dbt docs (`cd dbt_env && dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir . --port 8082`)
- `8501`: Streamlit Dashboard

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

- **Implementation:** `src/vector/build_embeddings.py` (batch Airflow task) & `src/vector/evaluate_ai.py` (manual blind scoring)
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

## 7. Troubleshooting (Codespaces)

| Issue | Cause | Fix |
| :--- | :--- | :--- |
| `bash: airflow: command not found` | `.venv_airflow` was not created yet or is not activated | Follow **Step 3** to create `.venv_airflow`, or run `source /workspaces/Group6_projcet/.venv_airflow/bin/activate`. |
| Airflow UI shows no `malaysia_env_data_platform_dag` | `airflow_home/airflow.cfg` points `dags_folder` to `airflow_home/dags` | Run `export AIRFLOW__CORE__DAGS_FOLDER="$(pwd)/dags"` (from `/workspaces/Group6_projcet`) before starting `airflow standalone`. |
| Airflow login shows `Bad Request: The referrer does not match the host.` (CSRF error) | Codespaces HTTPS port forwarding blocks cookies / mismatches host | Export `AIRFLOW__WEBSERVER__SECRET_KEY`, `ENABLE_PROXY_FIX=True`, `COOKIE_SECURE=True`, and `COOKIE_SAMESITE=None` (Step 4), restart Airflow, open port `8080` in a standalone browser (or Incognito) with `Ctrl+Shift+R`. |
| `ModuleNotFoundError: No module named 'pandas'` or `'psycopg2'` | Running main scripts while `(.venv_airflow)` is active | Run `deactivate` first so your terminal returns to `/home/codespace/.python/current/bin/python3`. Do **not** create or activate `.venv`. |
| `docker compose up -d` says `no configuration file provided: not found` | Running outside repo root or before pulling `docker-compose.yml` | Run `cd /workspaces/Group6_projcet && git pull origin main && ls -la docker-compose.yml`. |
| `data/lake/` only has empty folders | `data/lake/` is gitignored and starts empty in a fresh Codespace | Upload `data/raw/people_pack/{people.csv,interactions.csv}` (Step 1) and trigger `malaysia_env_data_platform_dag` (Step 4). |
| Standalone `dbt build` fails with dependency errors on `gold` views | `setup_rbac.py` created dependent security views on `gold` tables | Drop `gold` views first, run `cd dbt_env && dbt build --profiles-dir . && cd ..`, then run `python3 src/security/setup_rbac.py` (Step 5). |

## 8. Group Members & Responsibilities

| Name | Matric No. | Primary Responsibilities |
| :--- | :--- | :--- |
| **LI ZEHAO** | A207409 | Data collection, Bronze storage, profiling, and Silver cleaning |
| **WU ZHUXI** | A207359 | PostgreSQL, Gold star schema, dbt tests/contracts, and RBAC/RLS access control |
| **LYU HAOWEN** | A206795 | AI embeddings, pgvector, weather topic tagging, and 50-sample evaluation |
| **HAN HAOZHENG** | A207411 | Airflow DAG orchestration, Streamlit dashboard, and Codespaces integration |

*All members contribute to testing, documentation, the final report, and the presentation, with individual commits from each member's GitHub account.*

## 9. Attribution & AI Tool Statement

- Data provided by the Government of Malaysia open data portal (`data.gov.my`) and MET Malaysia under CC BY 4.0.
- Embedding model: `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`.