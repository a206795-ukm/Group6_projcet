import os
from pathlib import Path
import psycopg2
from psycopg2 import errors, sql
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "env_platform")
PG_ADMIN_USER = os.getenv("PG_USER", "de_admin")
PG_ADMIN_PASSWORD = os.getenv("PG_PASSWORD", "de_password")

BI_READER_USER = os.getenv("BI_READER_USER", "bi_reader")
BI_READER_PASSWORD = os.getenv("BI_READER_PASSWORD", "bi_reader_pw")

STATE_ANALYST_USER = os.getenv("STATE_ANALYST_USER", "state_analyst_selangor")
STATE_ANALYST_PASSWORD = os.getenv("STATE_ANALYST_PASSWORD", "selangor_pw")


def connect_as(user: str, password: str):
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=user,
        password=password,
    )


def ensure_role(cur, role_name: str, password: str):
    cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s;", (role_name,))
    if cur.fetchone():
        cur.execute(
            sql.SQL("ALTER ROLE {} WITH LOGIN PASSWORD %s;").format(sql.Identifier(role_name)),
            (password,),
        )
    else:
        cur.execute(
            sql.SQL("CREATE ROLE {} WITH LOGIN PASSWORD %s;").format(sql.Identifier(role_name)),
            (password,),
        )


def configure_rbac_and_rls():
    print("=== Step 1: Applying Least-Privilege RBAC & Row-Level Security (RLS) ===")
    conn = connect_as(PG_ADMIN_USER, PG_ADMIN_PASSWORD)
    try:
        with conn.cursor() as cur:
            # 1. Create or update non-admin analytical roles
            ensure_role(cur, BI_READER_USER, BI_READER_PASSWORD)
            ensure_role(cur, STATE_ANALYST_USER, STATE_ANALYST_PASSWORD)

            # 2. Tighten default PUBLIC permissions on silver & gold schemas
            cur.execute("REVOKE ALL ON SCHEMA silver FROM PUBLIC;")
            cur.execute("REVOKE ALL ON ALL TABLES IN SCHEMA silver FROM PUBLIC;")
            cur.execute("REVOKE ALL ON SCHEMA gold FROM PUBLIC;")
            cur.execute("REVOKE ALL ON ALL TABLES IN SCHEMA gold FROM PUBLIC;")

            # 3. Configure bi_reader: Gold-only read-only (no Silver access, no writes)
            cur.execute(
                sql.SQL("GRANT CONNECT ON DATABASE {} TO {};").format(
                    sql.Identifier(PG_DB), sql.Identifier(BI_READER_USER)
                )
            )
            cur.execute(
                sql.SQL("GRANT USAGE ON SCHEMA public, gold TO {};").format(
                    sql.Identifier(BI_READER_USER)
                )
            )
            cur.execute(
                sql.SQL("REVOKE ALL ON SCHEMA silver FROM {};").format(
                    sql.Identifier(BI_READER_USER)
                )
            )
            cur.execute(
                sql.SQL("REVOKE ALL ON ALL TABLES IN SCHEMA silver FROM {};").format(
                    sql.Identifier(BI_READER_USER)
                )
            )
            cur.execute(
                sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA gold TO {};").format(
                    sql.Identifier(BI_READER_USER)
                )
            )
            cur.execute(
                sql.SQL(
                    "ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA gold "
                    "GRANT SELECT ON TABLES TO {};"
                ).format(sql.Identifier(PG_ADMIN_USER), sql.Identifier(BI_READER_USER))
            )

            # 4. Configure state_analyst_selangor: RLS-restricted read-only on state mart
            cur.execute(
                sql.SQL("GRANT CONNECT ON DATABASE {} TO {};").format(
                    sql.Identifier(PG_DB), sql.Identifier(STATE_ANALYST_USER)
                )
            )
            cur.execute(
                sql.SQL("GRANT USAGE ON SCHEMA gold TO {};").format(
                    sql.Identifier(STATE_ANALYST_USER)
                )
            )
            cur.execute(
                sql.SQL("REVOKE ALL ON SCHEMA silver FROM {};").format(
                    sql.Identifier(STATE_ANALYST_USER)
                )
            )
            cur.execute(
                sql.SQL("REVOKE ALL ON ALL TABLES IN SCHEMA gold FROM {};").format(
                    sql.Identifier(STATE_ANALYST_USER)
                )
            )
            cur.execute(
                sql.SQL(
                    "GRANT SELECT ON gold.mart_state_risk_engagement TO {};"
                ).format(sql.Identifier(STATE_ANALYST_USER))
            )

            # 5. Enable Row-Level Security (RLS) on gold.mart_state_risk_engagement
            cur.execute("ALTER TABLE gold.mart_state_risk_engagement ENABLE ROW LEVEL SECURITY;")
            cur.execute("DROP POLICY IF EXISTS policy_bi_reader_all ON gold.mart_state_risk_engagement;")
            cur.execute("DROP POLICY IF EXISTS policy_selangor_only ON gold.mart_state_risk_engagement;")

            cur.execute(
                sql.SQL(
                    "CREATE POLICY policy_bi_reader_all ON gold.mart_state_risk_engagement "
                    "FOR SELECT TO {} USING (true);"
                ).format(sql.Identifier(BI_READER_USER))
            )
            cur.execute(
                sql.SQL(
                    "CREATE POLICY policy_selangor_only ON gold.mart_state_risk_engagement "
                    "FOR SELECT TO {} USING (LOWER(TRIM(state)) = 'selangor');"
                ).format(sql.Identifier(STATE_ANALYST_USER))
            )

        conn.commit()
        print(f"[OK] Roles '{BI_READER_USER}' and '{STATE_ANALYST_USER}' configured with RLS.")
    finally:
        conn.close()


def verify_access_controls():
    print("\n=== Step 2: Running Automated RBAC & RLS Isolation Tests ===")

    # --- Tests for bi_reader ---
    conn_bi = connect_as(BI_READER_USER, BI_READER_PASSWORD)
    try:
        # Test 1: Allowed to read Gold state mart (all states)
        with conn_bi.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM gold.mart_state_risk_engagement;")
            state_cnt = cur.fetchone()[0]
            assert state_cnt > 1, f"Expected multiple states for bi_reader, got {state_cnt}"
            print(f"[PASS 1/6] {BI_READER_USER} CAN read gold.mart_state_risk_engagement ({state_cnt} states).")

        # Test 2: Allowed to read Gold air pollution & vector tables
        with conn_bi.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM gold.fct_air_pollution_monthly;")
            air_cnt = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM gold.weather_forecast_embeddings;")
            vec_cnt = cur.fetchone()[0]
            assert air_cnt > 0 and vec_cnt > 0
            print(
                f"[PASS 2/6] {BI_READER_USER} CAN read gold facts & vectors "
                f"(air_pollution={air_cnt}, forecast_vectors={vec_cnt})."
            )

        # Test 3: BLOCKED from reading Silver layer
        with conn_bi.cursor() as cur:
            try:
                cur.execute("SELECT * FROM silver.people_anonymized LIMIT 1;")
                raise AssertionError("SECURITY FAILURE: bi_reader was able to read silver.people_anonymized!")
            except errors.InsufficientPrivilege:
                conn_bi.rollback()
                print(f"[PASS 3/6] {BI_READER_USER} BLOCKED from silver.people_anonymized (InsufficientPrivilege).")

        # Test 4: BLOCKED from writing/deleting in Gold layer
        with conn_bi.cursor() as cur:
            try:
                cur.execute("DELETE FROM gold.fct_weather_alerts;")
                conn_bi.rollback()
                raise AssertionError("SECURITY FAILURE: bi_reader was able to DELETE from gold!")
            except errors.InsufficientPrivilege:
                conn_bi.rollback()
                print(f"[PASS 4/6] {BI_READER_USER} BLOCKED from DELETE on gold.fct_weather_alerts (Read-only enforced).")
    finally:
        conn_bi.close()

    # --- Tests for state_analyst_selangor (RLS) ---
    conn_rls = connect_as(STATE_ANALYST_USER, STATE_ANALYST_PASSWORD)
    try:
        # Test 5: RLS restricts rows strictly to Selangor
        with conn_rls.cursor() as cur:
            cur.execute("SELECT state FROM gold.mart_state_risk_engagement;")
            visible_states = [r[0] for r in cur.fetchall()]
            assert len(visible_states) == 1 and visible_states[0].strip().lower() == "selangor", (
                f"RLS FAILURE: Expected only ['Selangor'], got {visible_states}"
            )
            print(f"[PASS 5/6] {STATE_ANALYST_USER} RLS verified -> visible rows restricted to {visible_states}.")

        # Test 6: BLOCKED from other Gold & Silver tables
        with conn_rls.cursor() as cur:
            try:
                cur.execute("SELECT * FROM silver.interactions_clean LIMIT 1;")
                raise AssertionError("SECURITY FAILURE: state_analyst_selangor accessed silver!")
            except errors.InsufficientPrivilege:
                conn_rls.rollback()
                print(f"[PASS 6/6] {STATE_ANALYST_USER} BLOCKED from silver.interactions_clean (InsufficientPrivilege).")
    finally:
        conn_rls.close()

    print("\n[ALL 6 RBAC & RLS SECURITY TESTS PASSED]")


if __name__ == "__main__":
    configure_rbac_and_rls()
    verify_access_controls()