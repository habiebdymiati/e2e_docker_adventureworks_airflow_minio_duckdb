"""
DAG: dag_hr_workforce
Deskripsi: Pipeline ETL HR Attrition & Workforce Analytics dari AdventureWorks
           ke Data Warehouse schema dwh dengan penamaan kolom PascalCase.
           Skenario: Analisis Tenure, Pay Rate, dan Mutasi Karyawan Dept Production & Engineering.

Pipeline  : check_connection → extract (Mapped) → transform → Load_to_fact_hr_workforce
Source    : HumanResources, Person schema (AdventureWorks)
Target    : schema dwh (fact_hr_workforce)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator

# ──────────────────────────────────────────────
# Konstanta
# ──────────────────────────────────────────────
CONN_ID       = "adventure_works"
TARGET_SCHEMA = "dwh"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

# ──────────────────────────────────────────────
# Helper
# ──────────────────────────────────────────────
def get_hook():
    return PostgresHook(postgres_conn_id=CONN_ID)

# ──────────────────────────────────────────────
# Task 1 — Check Connection
# ──────────────────────────────────────────────
def check_connection(**kwargs):
    """Verifikasi koneksi ke PostgreSQL database."""
    hook = get_hook()
    conn = hook.get_conn()
    cursor = conn.cursor()
    cursor.execute("SELECT version();")
    version = cursor.fetchone()
    print(f"[check_connection] Koneksi berhasil! {version}")
    cursor.close()
    conn.close()

# ──────────────────────────────────────────────
# Task 2 — Extract(Dynamic Task Mapping)
# ──────────────────────────────────────────────
def extract_table(table_config, **kwargs):
    """
    Mengekstrak data dari source table ke staging table.
    Menerapkan filter untuk Production & Engineering department.
    """
    source_schema = table_config["schema"]
    source_table = table_config["table"]
    target_table = f"stg_hr_{source_table.lower()}"
    
    hook = get_hook()
    
    # Memastikan target schema eksis sebelum staging table dibuat
    create_stg_query = f"""
    CREATE SCHEMA IF NOT EXISTS "{TARGET_SCHEMA}";
    
    DROP TABLE IF EXISTS "{TARGET_SCHEMA}"."{target_table}" CASCADE;
    CREATE TABLE "{TARGET_SCHEMA}"."{target_table}" AS 
    SELECT * FROM "{source_schema}"."{source_table}" WHERE 1=0;
    """
    hook.run(create_stg_query)
    
    # Filter spesifik departemen: Production & Engineering
    dept_filter_subquery = """
        SELECT edh."BusinessEntityID"
        FROM "HumanResources"."EmployeeDepartmentHistory" edh
        JOIN "HumanResources"."Department" d ON edh."DepartmentID" = d."DepartmentID"
        WHERE d."Name" IN ('Production', 'Engineering')
    """
    
    if source_table in ["Employee", "EmployeeDepartmentHistory", "EmployeePayHistory"]:
        extract_query = f"""
        INSERT INTO "{TARGET_SCHEMA}"."{target_table}"
        SELECT * FROM "{source_schema}"."{source_table}"
        WHERE "BusinessEntityID" IN ({dept_filter_subquery});
        """
    elif source_table == "Person":
        extract_query = f"""
        INSERT INTO "{TARGET_SCHEMA}"."{target_table}"
        SELECT * FROM "{source_schema}"."{source_table}"
        WHERE "BusinessEntityID" IN ({dept_filter_subquery});
        """
    else: # Untuk tabel Department itu sendiri
        extract_query = f"""
        INSERT INTO "{TARGET_SCHEMA}"."{target_table}"
        SELECT * FROM "{source_schema}"."{source_table}"
        WHERE "Name" IN ('Production', 'Engineering');
        """
        
    hook.run(extract_query)
    print(f"[extract] Berhasil ingest {source_schema}.{source_table} ke {target_table}")

# ──────────────────────────────────────────────
# Task 3 — Transform (PascalCase Columns)
# ──────────────────────────────────────────────
def transform(**kwargs):
    """
    Melakukan transformasi data dengan output kolom PascalCase terbungkus tanda kutip.
    """
    hook = get_hook()
    
    transform_query = f"""
    DROP TABLE IF EXISTS "{TARGET_SCHEMA}"."trf_hr_workforce" CASCADE;
    
    CREATE TABLE "{TARGET_SCHEMA}"."trf_hr_workforce" AS
    WITH latest_pay AS (
        SELECT 
            "BusinessEntityID",
            "Rate" AS latest_pay_rate,
            ROW_NUMBER() OVER (PARTITION BY "BusinessEntityID" ORDER BY "RateChangeDate" DESC) as rn
        FROM "{TARGET_SCHEMA}"."stg_hr_employeepayhistory"
    ),
    dept_history AS (
        SELECT 
            edh."BusinessEntityID",
            d."Name" AS department_name,
            (COUNT(edh."DepartmentID") OVER (PARTITION BY edh."BusinessEntityID") - 1) as dept_change_count,
            ROW_NUMBER() OVER (PARTITION BY edh."BusinessEntityID" ORDER BY COALESCE(edh."EndDate", '9999-12-31'::date) DESC) as rn
        FROM "{TARGET_SCHEMA}"."stg_hr_employeedepartmenthistory" edh
        -- FIX: Mengeluarkan alias d dari dalam tanda kutip ganda
        JOIN "{TARGET_SCHEMA}"."stg_hr_department" d ON edh."DepartmentID" = d."DepartmentID"
    )
    SELECT 
        e."BusinessEntityID" AS "EmployeeID",
        CONCAT(p."FirstName", ' ', p."MiddleName", ' ', p."LastName") AS "FullName",
        e."JobTitle" AS "JobTitle",
        dh.department_name AS "DepartmentName",
        e."HireDate" AS "HireDate",
        DATE_PART('year', AGE(NOW(), e."HireDate"))::NUMERIC(5,2) AS "TenureYears",
        lp.latest_pay_rate AS "LatestPayRate",
        CASE WHEN dh.dept_change_count >= 1 THEN TRUE ELSE FALSE END AS "IsMover",
        dh.dept_change_count AS "DeptChangeCount"
    FROM "{TARGET_SCHEMA}"."stg_hr_employee" e
    JOIN "{TARGET_SCHEMA}"."stg_hr_person" p ON e."BusinessEntityID" = p."BusinessEntityID"
    JOIN dept_history dh ON e."BusinessEntityID" = dh."BusinessEntityID" AND dh.rn = 1
    JOIN latest_pay lp ON e."BusinessEntityID" = lp."BusinessEntityID" AND lp.rn = 1;
    """
    hook.run(transform_query)
    print(f"[transform] Tabel trf_hr_workforce berhasil dibuat.")

# ──────────────────────────────────────────────
# Task 4 — Load
# ──────────────────────────────────────────────
def Load_to_fact_hr_workforce(**kwargs):
    """
    Memuat data ke dwh.fact_hr_workforce dengan memastikan skema tabel di-drop dan dibuat baru.
    """
    hook = get_hook()
    
    ddl_fact_query = f"""
    -- Pastikan schema eksis
    CREATE SCHEMA IF NOT EXISTS "{TARGET_SCHEMA}";
    
    -- FIX: Drop tabel lama agar struktur kolom case-sensitive yang baru bisa diterapkan
    DROP TABLE IF EXISTS "{TARGET_SCHEMA}"."fact_hr_workforce" CASCADE;
    
    -- Membuat ulang tabel baru dengan kolom PascalCase
    CREATE TABLE "{TARGET_SCHEMA}"."fact_hr_workforce" (
        "EmployeeID" INT PRIMARY KEY,
        "FullName" VARCHAR,
        "JobTitle" VARCHAR,
        "DepartmentName" VARCHAR,
        "HireDate" DATE,
        "TenureYears" NUMERIC(5,2),
        "LatestPayRate" NUMERIC(10,2),
        "IsMover" BOOLEAN,
        "DeptChangeCount" INT,
        "LoadTimestamp" TIMESTAMP
    );
    
    -- Insert data dari tabel trf
    INSERT INTO "{TARGET_SCHEMA}"."fact_hr_workforce" (
        "EmployeeID", "FullName", "JobTitle", "DepartmentName", "HireDate", 
        "TenureYears", "LatestPayRate", "IsMover", "DeptChangeCount", "LoadTimestamp"
    )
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
        NOW() AS "LoadTimestamp"
    FROM "{TARGET_SCHEMA}"."trf_hr_workforce";
    """
    hook.run(ddl_fact_query)
    print(f"[Load_to_fact_hr_workforce] Data sukses dimuat ke dwh.fact_hr_workforce.")

# ──────────────────────────────────────────────
# Alur Orkestrasi DAG
# ──────────────────────────────────────────────
with DAG(
    dag_id="dag_hr_workforce",
    default_args=default_args,
    description="Pipeline ETL HR Attrition & Workforce Analytics",
    schedule_interval=None,
    catchup=False,
) as dag:

    task_check_conn = PythonOperator(
        task_id="check_connection",
        python_callable=check_connection,
    )

    source_tables_kwargs = [
        {"table_config": {"schema": "HumanResources", "table": "Employee"}},
        {"table_config": {"schema": "HumanResources", "table": "EmployeeDepartmentHistory"}},
        {"table_config": {"schema": "HumanResources", "table": "EmployeePayHistory"}},
        {"table_config": {"schema": "HumanResources", "table": "Department"}},
        {"table_config": {"schema": "Person", "table": "Person"}},
    ]

    task_extract = PythonOperator.partial(
        task_id="extract",
        python_callable=extract_table,
    ).expand(op_kwargs=source_tables_kwargs)

    task_transform = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    task_dim_modeling = PythonOperator(
        task_id="Load_to_fact_hr_workforce",
        python_callable=Load_to_fact_hr_workforce,
    )

    task_check_conn >> task_extract >> task_transform >> task_dim_modeling
