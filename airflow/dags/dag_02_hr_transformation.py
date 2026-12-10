import os
os.environ["AIRFLOW__CORE__MP_START_METHOD"] = "spawn"
import socket
import logging
from datetime import datetime, timedelta

import duckdb
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable

log = logging.getLogger(__name__)

# ── Config ───────────────────────────────────────────────────
MINIO_ENDPOINT = Variable.get("MINIO_ENDPOINT") 
MINIO_ACCESS   = Variable.get("MINIO_ACCESS_KEY") 
MINIO_SECRET   = Variable.get("MINIO_SECRET_KEY") 
MINIO_BUCKET   = Variable.get("MINIO_BUCKET") 
DUCKDB_PATH    = "/opt/airflow/dags/repo/hr_dwh.duckdb"
S3_PREFIX      = f"s3://{MINIO_BUCKET}"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# ── Helpers ───────────────────────────────────────────────────
def _resolve_endpoint(endpoint: str, port: int) -> str:
    host = endpoint.split(":")[0]
    try:
        ip = socket.gethostbyname(host)
        return f"{ip}:{port}"
    except OSError:
        return endpoint

def get_duckdb_conn() -> duckdb.DuckDBPyConnection:
    """Membuka koneksi DuckDB dan konfigurasi ekstensi HTTPFS S3."""
    os.makedirs(os.path.dirname(DUCKDB_PATH), exist_ok=True)
    
    # Optional fix if your task still hangs: Use read_only=False configuration configurations explicitly
    conn = duckdb.connect(DUCKDB_PATH)
    
    conn.execute("INSTALL httpfs;")
    conn.execute("LOAD httpfs;")
    
    s3_endpoint = _resolve_endpoint(MINIO_ENDPOINT, 9000)
    conn.execute(f"SET s3_endpoint='{s3_endpoint}';")
    conn.execute(f"SET s3_access_key_id='{MINIO_ACCESS}';")
    conn.execute(f"SET s3_secret_access_key='{MINIO_SECRET}';")
    conn.execute("SET s3_use_ssl=false;")
    conn.execute("SET s3_url_style='path';")
    return conn


def get_partition_path(folder: str, logical_date: str) -> str:
    return f"{S3_PREFIX}/raw/{folder}/dt={logical_date}/data.parquet"

# ════════════════════════════════════════════════════════════
# TASK FUNCTIONS
# ════════════════════════════════════════════════════════════

def setup_duckdb_s3(**context):
    """Memvalidasi trigger payload, inisialisasi schema DB dan verifikasi network."""
    dag_run_conf = context.get('dag_run').conf
    if dag_run_conf.get('status') != "ingestion_success":
        raise ValueError("❌ Trigger status tidak valid. Transformasi dibatalkan.")

    conn = get_duckdb_conn()
    try:
        for schema in ["bronze", "silver", "gold"]:
            conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")
        log.info("✅ Inisialisasi skema DB [bronze, silver, gold] berhasil.")
    finally:
        conn.close()

def create_bronze_layer(**context):
    """Memetakan file Parquet mentah dari MinIO menjadi View abstrak di DuckDB (Tanpa Copy)."""
    logical_date = context["ds"]
    conn = get_duckdb_conn()
    
    bronze_maps = {
        "employee":                  "employee",
        "employee_department_history": "employee_department_history",
        "employee_pay_history":        "employee_pay_history",
        "department":                "department",
        "person":                    "person"
    }
    
    try:
        for view_name, folder in bronze_maps.items():
            path = get_partition_path(folder, logical_date)
            conn.execute(f"DROP VIEW IF EXISTS bronze.{view_name};")
            conn.execute(f"CREATE VIEW bronze.{view_name} AS SELECT * FROM read_parquet('{path}');")
            
            cnt = conn.execute(f"SELECT COUNT(*) FROM bronze.{view_name}").fetchone()[0]
            log.info(f"✅ View bronze.{view_name} siap digunakan ({cnt:,} baris terdeteksi).")
    finally:
        conn.close()

def create_silver_layer(**context):
    """Cleanse, JOIN, dan menghitung indikator mutasi/pay rate ke dalam physical staging table."""
    conn = get_duckdb_conn()
    try:
        log.info("Memproses transformasi data ke Silver Layer...")
        
        # 1. Isolasi Pay Rate Terakhir
        conn.execute("DROP TABLE IF EXISTS silver.trf_latest_pay;")
        conn.execute("""
            CREATE TABLE silver.trf_latest_pay AS
            SELECT 
                "BusinessEntityID",
                "Rate" AS latest_pay_rate,
                ROW_NUMBER() OVER (PARTITION BY "BusinessEntityID" ORDER BY "RateChangeDate" DESC) as rn
            FROM bronze.employee_pay_history
        """)

        # 2. Isolasi Riwayat Departemen Akhir & Hitung Total Mutasi Kerja (Handle Null EndDate)
        conn.execute("DROP TABLE IF EXISTS silver.trf_dept_history;")
        conn.execute("""
            CREATE TABLE silver.trf_dept_history AS
            SELECT 
                edh."BusinessEntityID",
                d."Name" AS department_name,
                (COUNT(edh."DepartmentID") OVER (PARTITION BY edh."BusinessEntityID") - 1) as dept_change_count,
                ROW_NUMBER() OVER (PARTITION BY edh."BusinessEntityID" ORDER BY COALESCE(edh."EndDate", '9999-12-31'::date) DESC) as rn
            FROM bronze.employee_department_history edh
            JOIN bronze.department d ON edh."DepartmentID" = d."DepartmentID"
        """)

        # 3. Konsolidasi Data Utama Menjadi Core Workforce Table
        conn.execute("DROP TABLE IF EXISTS silver.trf_hr_workforce;")
        conn.execute("""
            CREATE TABLE silver.trf_hr_workforce AS
            SELECT 
                e."BusinessEntityID" AS "EmployeeID",
                CONCAT(p."FirstName", ' ', COALESCE(p."MiddleName" || ' ', ''), p."LastName") AS "FullName",
                e."JobTitle" AS "JobTitle",
                dh.department_name AS "DepartmentName",
                e."HireDate" AS "HireDate",
                (DATE_DIFF('day', e."HireDate", CURRENT_DATE) / 365)::NUMERIC(5,2) AS "TenureYears",
                lp.latest_pay_rate AS "LatestPayRate",
                CASE WHEN dh.dept_change_count >= 1 THEN TRUE ELSE FALSE END AS "IsMover",
                dh.dept_change_count AS "DeptChangeCount"
            FROM bronze.employee e
            JOIN bronze.person p ON e."BusinessEntityID" = p."BusinessEntityID"
            JOIN silver.trf_dept_history dh ON e."BusinessEntityID" = dh."BusinessEntityID" AND dh.rn = 1
            JOIN silver.trf_latest_pay lp ON e."BusinessEntityID" = lp."BusinessEntityID" AND lp.rn = 1;
        """)
        
        cnt = conn.execute("SELECT COUNT(*) FROM silver.trf_hr_workforce").fetchone()[0]
        log.info(f"✅ Silver Layer Berhasil Terbentuk: silver.trf_hr_workforce ({cnt:,} records).")
    finally:
        conn.close()

def create_gold_layer(**context):
    """Membentuk Fact Table final yang siap dikonsumsi untuk kebutuhan analytics query (BI Ready)."""
    logical_date = context["ds"]
    conn = get_duckdb_conn()
    try:
        log.info("Membuat tabel dwh.fact_hr_workforce di Gold Layer...")
        conn.execute("DROP TABLE IF EXISTS gold.fact_hr_workforce;")
        conn.execute(f"""
            CREATE TABLE gold.fact_hr_workforce AS
            SELECT
                "EmployeeID",
                "FullName",
                "JobTitle",
                "DepartmentName",
                "HireDate",
                "TenureYears",
                "LatestPayRate",
                "IsMover",
                "DeptChangeCount",
                CURRENT_TIMESTAMP       AS "LoadTimestamp",
                '{logical_date}'::DATE  AS "BatchDate"
            FROM silver.trf_hr_workforce;
        """)
        cnt = conn.execute("SELECT COUNT(*) FROM gold.fact_hr_workforce").fetchone()[0]
        log.info(f"✅ Gold Layer Selesai: gold.fact_hr_workforce ({cnt:,} baris siap dianalisis).")
    finally:
        conn.close()

# ── DAG Definition ───────────────────────────────────────────
with DAG(
    dag_id="dag_hr_transformation",
    default_args=default_args,
    description="Layer Transform: Memproses data raw parquet MinIO menuju Fact Table DuckDB",
    schedule_interval=None, # Dijalankan via trigger dari Ingestion DAG
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["hr", "transformation", "duckdb"],
) as dag:

    task_setup = PythonOperator(
        task_id="setup_duckdb_s3",
        python_callable=setup_duckdb_s3,
    )

    task_bronze = PythonOperator(
        task_id="create_bronze_layer",
        python_callable=create_bronze_layer,
    )

    task_silver = PythonOperator(
        task_id="create_silver_layer",
        python_callable=create_silver_layer,
    )

    task_gold = PythonOperator(
        task_id="create_gold_layer",
        python_callable=create_gold_layer,
    )

    # Arsitektur sekuensial linear data pipeline (Medallion Pattern)
    task_setup >> task_bronze >> task_silver >> task_gold
