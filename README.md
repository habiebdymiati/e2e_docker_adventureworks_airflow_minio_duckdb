# Pipeline ELT AdventureWorks: Airflow, MinIO, dan DuckDB

Pipeline data end-to-end yang memindahkan data AdventureWorks dari PostgreSQL ke data lake (MinIO), lalu mengolahnya di DuckDB menjadi tabel fakta siap analisis. Seluruh proses dijadwalkan Apache Airflow dan berjalan di container.

Repositori ini adalah ruang kerja selama bootcamp Data Engineering, sehingga selain pipeline utama di atas, di dalamnya juga ada jalur batch dengan Spark, HDFS, dan Hive, serta beberapa DAG latihan kelas.

## Masalah yang diselesaikan

Data penjualan dan SDM AdventureWorks tersimpan di database operasional. Menjalankan analitik langsung di sana membebani sistem sumber, dan tidak ada salinan data per hari yang bisa diolah ulang. Pipeline ini memisahkan tiga hal:

- **penyimpanan mentah** di MinIO, sebagai berkas Parquet per tanggal;
- **pengolahan** di DuckDB, yang membaca Parquet langsung dari MinIO tanpa mengunduhnya;
- **penjadwalan** di Airflow, dengan validasi setelah pengambilan data.

## Arsitektur

![Desain sistem](docs/desain-sistem.png)

```
PostgreSQL (AdventureWorks)
        |
        |  Airflow: DAG ingestion (pandas + pyarrow)
        v
MinIO  raw/<tabel>/dt=<tanggal>/data.parquet
        |
        |  Airflow: DAG transformasi (DuckDB + httpfs)
        v
DuckDB  bronze  ->  silver  ->  gold
        (view)      (tabel)     (tabel fakta)
```

| Layer | Isi | Bentuk |
|---|---|---|
| raw | Salinan tabel sumber per tanggal proses | Parquet di MinIO |
| bronze | View yang membaca Parquet di MinIO, tanpa menyalin data | View DuckDB |
| silver | Hasil pembersihan, join, dan perhitungan | Tabel DuckDB |
| gold | Tabel fakta akhir dengan kolom audit `LoadTimestamp` dan `BatchDate` | Tabel DuckDB |

## Pipeline utama

### 1. Kinerja penjualan

| DAG | Jadwal | Tahap |
|---|---|---|
| `elt_01_ingestion` | harian | `check_connections` → `ingest_tables` (satu task per tabel, dynamic task mapping) → `validate_ingestion` |
| `elt_02_transform_duckdb` | harian | `setup_duckdb_s3` → `create_bronze_layer` → `create_silver_layer` → `create_gold_layer` |

Tabel sumber: `Sales.SalesOrderHeader`, `Sales.SalesOrderDetail`, `Sales.SalesTerritory`, `Production.Product`, `Production.ProductSubcategory`, `Production.ProductCategory`.

Hasil di DuckDB (`airflow/dags/repo/dwh.duckdb`):

| Tabel | Baris | Keterangan |
|---|---|---|
| `silver.stg_sales_orders` | 121.317 | Baris order yang sudah digabung dengan header dan wilayah |
| `silver.stg_products` | 304 | Produk dengan kategori dan subkategori |
| `silver.trf_sales_summary` | 2.446 | Ringkasan per produk dan wilayah |
| `gold.fact_sales_performance` | 2.446 | Pendapatan, jumlah terjual, harga rata-rata, dan margin per produk dan wilayah |

### 2. Tenaga kerja (SDM)

| DAG | Jadwal | Tahap |
|---|---|---|
| `dag_hr_ingestion` | harian | `check_connections` → `ingest_tables` → `validate_ingestion` → `trigger_transformation` |
| `dag_hr_transformation` | dipicu DAG ingestion | `setup_duckdb_s3` → `create_bronze_layer` → `create_silver_layer` → `create_gold_layer` |

Tabel sumber: `HumanResources.Employee`, `EmployeeDepartmentHistory`, `EmployeePayHistory`, `Department`, dan `Person.Person`. Data yang diambil dibatasi pada departemen Production dan Engineering.

Aturan hitung di silver:

- `TenureYears`: masa kerja dalam tahun, dihitung dari `HireDate`;
- `LatestPayRate`: tarif upah terbaru dari riwayat upah;
- `DeptChangeCount`: jumlah perpindahan departemen;
- `IsMover`: bernilai benar bila pegawai pernah berpindah departemen.

Hasil di DuckDB (`airflow/dags/repo/hr_dwh.duckdb`): `gold.fact_hr_workforce` berisi 187 pegawai.

DAG transformasi tidak punya jadwal sendiri. DAG ingestion memicunya setelah validasi berhasil, sehingga transformasi tidak pernah berjalan di atas data yang gagal diambil.

## Jalur batch: Spark, HDFS, dan Hive

Jalur kedua mengolah data yang sama dengan PySpark. DAG `day43_adventureworks_batch_pipeline` menjalankan job Spark di container terpisah:

```
extract_to_hdfs -> register_hive_tables -> verify_raw_tables
   -> transform_sales, transform_hr, transform_vendor, transform_rfm
   -> validate_curated -> notify_complete
```

Job di `jobs/` menghasilkan delapan tabel di database Hive `adventureworks_curated`:

| Job | Tabel hasil |
|---|---|
| `sales_pipeline.py` | `fact_sales_performance`, `monthly_sales_summary`, `territory_yoy`, `top_products` |
| `hr_pipeline.py` | `fact_hr_workforce` |
| `vendor_pipeline.py` | `fact_vendor_performance`, `vendor_overall_ranking` |
| `rfm_pipeline.py` | `fact_customer_rfm` |

Jalur ini juga bisa dijalankan tanpa Airflow lewat `run_pipeline.sh`.

## Teknologi

| Peran | Alat |
|---|---|
| Sumber data | PostgreSQL 16 berisi AdventureWorks |
| Orkestrasi | Apache Airflow 2.9.3 (LocalExecutor) |
| Data lake | MinIO (kompatibel S3) |
| Mesin olah | DuckDB dengan ekstensi httpfs |
| Batch | PySpark 3.5.0, Hadoop 3.3.6 (HDFS), Hive Metastore |
| Bahasa | Python, SQL |
| Container | Docker atau Podman |

## Isi repositori

| Path | Isi |
|---|---|
| `airflow/dags/` | Seluruh DAG |
| `airflow/docker-compose.yaml` | Airflow (webserver, scheduler) dan database metadatanya |
| `airflow/docker-compose-minio.yaml` | MinIO dan pembuat bucket |
| `airflow/ELT_PIPELINE_GUIDE.md` | Panduan penyiapan langkah demi langkah |
| `airflow/dags/repo/` | Berkas DuckDB hasil pipeline |
| `jobs/`, `utils/`, `configs/pipeline.yaml` | Job PySpark, fungsi bantu, dan konfigurasinya |
| `docker-compose.hadoop.yml`, `hadoop/`, `hive/` | HDFS dan Hive Metastore |
| `docker-compose.spark.yml` | Container Spark dan JupyterLab |
| `Dockerfile`, `build.sh`, `install-*.sql` | Image PostgreSQL AdventureWorks |
| `run_pipeline.sh` | Menjalankan jalur batch tanpa Airflow |

## Cara menjalankan pipeline utama

Prasyarat: Docker atau Podman beserta Compose. Rincian tiap langkah, termasuk pemecahan masalah, ada di `airflow/ELT_PIPELINE_GUIDE.md`. Contoh di bawah memakai `docker`; bila memakai Podman, ganti dengan `podman`.

1. **Jalankan MinIO.** Nama proyek `elt_pipeline` membuat network `elt_pipeline_elt-net`, yang juga dipakai Airflow dan PostgreSQL. Bucket `adventureworks-elt` dibuat otomatis.

   ```bash
   cd airflow
   docker compose -p elt_pipeline -f docker-compose-minio.yaml up -d
   ```

2. **Jalankan PostgreSQL AdventureWorks**, lalu hubungkan ke network yang sama.

   ```bash
   docker run -d --name adventureworks-pg -p 5433:5432 \
     -e POSTGRES_PASSWORD=<kata_sandi> chriseaton/adventureworks:postgres
   docker network connect elt_pipeline_elt-net adventureworks-pg
   ```

3. **Bangun image dan jalankan Airflow.**

   ```bash
   docker build -t airflow_image .
   docker compose up -d
   ```

4. **Isi konfigurasi Airflow** lewat menu Admin di `http://localhost:8080`.

   | Jenis | Nama | Isi |
   |---|---|---|
   | Variable | `MINIO_ENDPOINT` | `elt_minio:9000` |
   | Variable | `MINIO_ACCESS_KEY` | pengguna MinIO |
   | Variable | `MINIO_SECRET_KEY` | kata sandi MinIO |
   | Variable | `MINIO_BUCKET` | `adventureworks-elt` |
   | Connection | `adventure_works` | Postgres, host `adventureworks-pg`, port 5432, database `postgres` |

5. **Jalankan DAG.** Untuk penjualan, jalankan `elt_01_ingestion` lalu `elt_02_transform_duckdb`. Untuk SDM, cukup jalankan `dag_hr_ingestion`; transformasinya terpicu sendiri.

6. **Periksa hasil.** Berkas Parquet terlihat di konsol MinIO (`http://localhost:9001`), dan tabel gold bisa dibuka dari berkas DuckDB di `airflow/dags/repo/` dengan DBeaver atau DuckDB CLI.

## Studi kasus El Niño

Latihan kelas yang memakai stack yang sama (Airflow, MinIO, DuckDB) untuk data cuaca. DAG `elnino_etl_pipeline` menarik data historis dan prakiraan dari API Open-Meteo untuk 15 kota, menyimpannya sebagai JSON di MinIO, lalu membentuk star schema di DuckDB: 2 dimensi, 4 tabel fakta (cuaca, risiko kekeringan, risiko karhutla, prioritas mitigasi), dan 4 tabel gold. Tiap tabel fakta berisi 5.685 baris, satu baris per kota per hari. Rinciannya ada di `In_Class_Exercise_El_Nino_ETL.md`.

![Desain sistem studi kasus El Niño](docs/desain-sistem-elnino.png)

## DAG lain di repositori

| DAG | Keterangan |
|---|---|
| `adventure_works_sales_performance`, `dag_multiple_ingestion_sales` | Versi awal pipeline penjualan |
| `dag_hr_workforce` | Versi awal pipeline SDM dalam satu DAG |
| `elnino_etl_pipeline` | Latihan kelas: data cuaca Open-Meteo ke MinIO dan DuckDB (lihat `In_Class_Exercise_El_Nino_ETL.md`) |
| `assignment_csv_to_hive_ingestion` | Tugas pemuatan CSV ke Hive |
| `4a-simple_dynamic_task_mapping`, `4b-simple-xcom`, `dag_with_xcom`, `dag_with_variable` | Latihan fitur Airflow |
| `test_connections` | Pemeriksaan koneksi ke PostgreSQL dan MinIO |

## Catatan

- Kata sandi dan kunci di berkas Compose adalah nilai bawaan untuk lingkungan lokal. Ganti semuanya sebelum dipakai di lingkungan lain.
- Tabel silver dan gold dibuat ulang penuh setiap kali DAG berjalan (drop lalu create), sehingga pengulangan tidak menggandakan data. Riwayat per hari tersimpan di layer raw, bukan di gold.
- `install-d.sql` tidak disertakan karena ukurannya melebihi batas GitHub. Berkas ini diunduh oleh `build.sh` bila image PostgreSQL ingin dibangun sendiri.
- Panduan penyiapan MinIO dan DuckDB diadaptasi dari materi kelas; sumbernya dicantumkan di `airflow/ELT_PIPELINE_GUIDE.md`.
