#!/usr/bin/env python
# jobs/assignment_pyspark_job.py

from pyspark.sql import SparkSession

def main():
    print("=== Memulai Ingesti Data: CSV → Hive Metastore ===")
    
    # Inisialisasi SparkSession dengan dukungan Hive
    spark = SparkSession.builder \
        .appName("CSV to Hive Ingestion") \
        .config("spark.sql.catalogImplementation", "hive") \
        .enableHiveSupport() \
        .getOrCreate()
        
    # Lokasi file CSV sumber
    orders_csv_path = "/opt/airflow/data/orders.csv"
    order_items_csv_path = "/opt/airflow/data/order_items.csv"
    
    # Membaca data CSV mentah
    print("Membaca raw CSV...")
    df_orders_raw = spark.read.csv(orders_csv_path, header=True, inferSchema=True)
    df_order_items_raw = spark.read.csv(order_items_csv_path, header=True, inferSchema=True)
    
    # Membuat database raw di Hive jika belum ada
    spark.sql("CREATE DATABASE IF NOT EXISTS assignment_raw")
    
    # Menyimpan langsung ke Hive Metastore (Format Parquet)
    print("Menyimpan raw data ke Hive Metastore...")
    df_orders_raw.write.format("parquet").mode("overwrite").saveAsTable("assignment_raw.orders")
    df_order_items_raw.write.format("parquet").mode("overwrite").saveAsTable("assignment_raw.order_items")
        
    print("=== Ingesti Selesai. Tabel tersedia di assignment_raw.* ===")
    spark.stop()

if __name__ == "__main__":
    main()
