from pyspark.sql import functions as F

# ==========================================
# 1. NEON POSTGRESQL CONNECTION DETAILS
# ==========================================
pg_host = ""          # e.g., ep-cool-darkness-123456.us-east-2.aws.neon.tech
pg_db = "neondb"
pg_user = ""          # e.g., neondb_owner
pg_password = ""

jdbc_url = f"jdbc:postgresql://{pg_host}:5432/{pg_db}?sslmode=require"
connection_properties = {
    "user": pg_user,
    "password": pg_password,
    "driver": "org.postgresql.Driver"
}

# ==========================================
# 2. CREATE LOCAL WATERMARK TABLE (DELTA)
# ==========================================
spark.sql("""
CREATE TABLE IF NOT EXISTS default.bronze_watermark (
    table_name STRING,
    last_watermark TIMESTAMP
) USING DELTA
""")

# Initialize watermark if empty
if spark.table("default.bronze_watermark").count() == 0:
    spark.sql("""
    INSERT INTO default.bronze_watermark VALUES
        ('customers', TIMESTAMP '2026-01-01 00:00:00'),
        ('orders', TIMESTAMP '2026-01-01 00:00:00')
    """)

# ==========================================
# 3. INCREMENTAL INGESTION FUNCTION
# ==========================================
def ingest_table_incremental(table_name):
    # Read last watermark from Delta table
    wm_row = (
        spark.table("default.bronze_watermark")
        .filter(F.col("table_name") == table_name)
        .select("last_watermark")
        .collect()[0]
    )
    last_wm = wm_row["last_watermark"]
    print(f"[{table_name}] Last Watermark: {last_wm}")

    # Pushdown query to Neon PostgreSQL (Only fetch new/updated rows!)
    pushdown_query = f"(SELECT * FROM {table_name} WHERE updated_at > '{last_wm}') AS src"
    
    df_new = (
        spark.read.jdbc(
            url=jdbc_url,
            table=pushdown_query,
            properties=connection_properties
        )
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit("neon_postgres"))
    )

    new_count = df_new.count()
    print(f"[{table_name}] Incremental records fetched: {new_count}")

    if new_count > 0:
        # Append raw records to Bronze Delta table
        bronze_table = f"default.bronze_{table_name}"
        df_new.write.format("delta").mode("append").saveAsTable(bronze_table)

        # Update watermark to max(updated_at) from newly ingested batch
        max_wm = df_new.agg(F.max("updated_at")).collect()[0][0]
        spark.sql(f"""
            UPDATE default.bronze_watermark
            SET last_watermark = TIMESTAMP '{max_wm}'
            WHERE table_name = '{table_name}'
        """)
        print(f"[{table_name}] Updated Watermark to: {max_wm}\n")
    else:
        print(f"[{table_name}] No new records to ingest.\n")

# Run Incremental Ingestion for both tables
ingest_table_incremental("customers")
ingest_table_incremental("orders")
