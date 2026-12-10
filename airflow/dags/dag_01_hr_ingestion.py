import io
import socket
import logging
from datetime import datetime, timedelta

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from minio import Minio

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.dagrun_operator import TriggerDagRunOperator

log = logging.getLogger(__name__)

# ── Config ───────────────────────────────────────────────────
AW_CONN_ID     = "adventure_works"
MINIO_ENDPOINT = Variable.get("MINIO_ENDPOINT") 
MINIO_ACCESS   = Variable.get("MINIO_ACCESS_KEY") 
MINIO_SECRET   = Variable.get("MINIO_SECRET_KEY") 
MINIO_BUCKET   = Variable.get("MINIO_BUCKET") 
MINIO_SECURE   = False

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}

# ── Tabel Sumber (HR Case 1) ─────────────────────────────────
INGEST_TABLES = [
    {"schema": "HumanResources", "table": "Employee",                  "folder": "employee"},
    {"schema": "HumanResources", "table": "EmployeeDepartmentHistory", "folder": "employee_department_history"},
    {"schema": "HumanResources", "table": "EmployeePayHistory",        "folder": "employee_pay_history"},
    {"schema": "HumanResources", "table": "Department",                "folder": "department"},
    {"schema": "Person",         "table": "Person",                    "folder": "person"},
]

# ── Helpers ───────────────────────────────────────────────────
def _resolve_endpoint(endpoint: str, port: int) -> str:
    host = endpoint.split(":")[0]
    try:
        ip = socket.gethostbyname(host)
        return f"{ip}:{port}"
    except OSError:
        return endpoint

def get_minio() -> Minio:
    endpoint = _resolve_endpoint(MINIO_ENDPOINT, 9000)
    return Minio(endpoint=endpoint, access_key=MINIO_ACCESS, secret_key=MINIO_SECRET, secure=MINIO_SECURE)

def df_to_parquet_bytes(df: pd.DataFrame) -> bytes:
    table  = pa.Table.from_pandas(df, preserve_index=False)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    return buffer.getvalue()

# ════════════════════════════════════════════════════════════
# TASK FUNCTIONS
# ════════════════════════════════════════════════════════════

def check_connections(**context):
    """Verifikasi koneksi PostgreSQL dan MinIO bucket."""
    hook = PostgresHook(postgres_conn_id=AW_CONN_ID)
    conn = hook.get_conn()
    cur  = conn.cursor()
    cur.execute("SELECT version();")
    ver  = cur.fetchone()[0]
    cur.close()
    conn.close()
    log.info(f"✅ PostgreSQL Connected → {ver[:50]}")

    client = get_minio()
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)
        log.info(f"✅ Bucket '{MINIO_BUCKET}' telah dibuat.")
    else:
        log.info(f"✅ MinIO Connected → bucket '{MINIO_BUCKET}' eksis.")

def ingest_table(schema: str, table: str, folder: str, **context):
    """Ingest tabel HR dari PostgreSQL ke MinIO (Parquet) dengan filter departemen."""
    logical_date = context["ds"]
    object_path  = f"raw/{folder}/dt={logical_date}/data.parquet"
    hook = PostgresHook(postgres_conn_id=AW_CONN_ID)

    # Subquery filter: hanya Production & Engineering
    dept_filter_subquery = """
        SELECT edh."BusinessEntityID"
        FROM "HumanResources"."EmployeeDepartmentHistory" edh
        JOIN "HumanResources"."Department" d ON edh."DepartmentID" = d."DepartmentID"
        WHERE d."Name" IN ('Production', 'Engineering')
    """

    if table in ["Employee", "EmployeeDepartmentHistory", "EmployeePayHistory", "Person"]:
        sql = f'SELECT * FROM "{schema}"."{table}" WHERE "BusinessEntityID" IN ({dept_filter_subquery})'
    else: # Khusus tabel Department itu sendiri
        sql = f'SELECT * FROM "{schema}"."{table}" WHERE "Name" IN (\'Production\', \'Engineering\')'

    log.info(f"Extracting {schema}.{table} dengan filter...")
    df = hook.get_pandas_df(sql)

    # Menghapus timezone awareness agar kompatibel penuh dengan format Parquet
    for col in df.select_dtypes(include=["datetimetz"]).columns:
        df[col] = df[col].dt.tz_localize(None)

    data   = df_to_parquet_bytes(df)
    client = get_minio()
    client.put_object(
        bucket_name=MINIO_BUCKET,
        object_name=object_path,
        data=io.BytesIO(data),
        length=len(data),
        content_type="application/octet-stream"
    )
    
    log.info(f"✅ {table}: {len(df):,} baris berhasil di-upload.")
    return {"table": table, "path": object_path, "rows": len(df)}

def validate_ingestion(**context):
    """Validasi fungsional file Parquet di MinIO S3 storage."""
    client = get_minio()
    ti     = context["ti"]
    ingest_results = ti.xcom_pull(task_ids="ingest_tables")
    
    if not ingest_results:
        raise ValueError("❌ Tidak ada metadata hasil ingesti yang terekam di XCom!")

    for item in ingest_results:
        path = item["path"]
        try:
            resp = client.get_object(MINIO_BUCKET, path)
            buf  = io.BytesIO(resp.read())
            schema_pq = pq.read_schema(buf)
            log.info(f"✅ Validasi Berhasil untuk {item['table']}: {item['rows']} baris | {len(schema_pq.names)} kolom")
        except Exception as e:
            raise ValueError(f"❌ File Parquet korup/tidak ditemukan pada path s3://{MINIO_BUCKET}/{path}: {str(e)}")

# ── DAG Definition ───────────────────────────────────────────
with DAG(
    dag_id="dag_hr_ingestion",
    default_args=default_args,
    description="Layer Ingestion: Ingest data HR ke MinIO Parquet",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["hr", "ingestion", "minio"],
) as dag:

    task_check = PythonOperator(
        task_id="check_connections",
        python_callable=check_connections,
    )

    task_ingest = PythonOperator.partial(
        task_id="ingest_tables",
        python_callable=ingest_table,
    ).expand(op_kwargs=INGEST_TABLES)

    task_validate = PythonOperator(
        task_id="validate_ingestion",
        python_callable=validate_ingestion,
    )

    # Cross-DAG Communication: Memicu Transform DAG setelah validasi sukses
    task_trigger_transform = TriggerDagRunOperator(
        task_id="trigger_transformation",
        trigger_dag_id="dag_hr_transformation",
        conf={"status": "ingestion_success"},
    )

    task_check >> task_ingest >> task_validate >> task_trigger_transform
