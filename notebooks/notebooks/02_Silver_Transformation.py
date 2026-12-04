from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# ==========================================
# 1. SILVER CUSTOMERS (CLEAN + DELTA MERGE)
# ==========================================
bronze_customers_df = spark.table("default.bronze_customers")

# Deduplicate by customer_id keeping latest updated_at, fill null email
cust_window = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())

silver_customers_df = (
    bronze_customers_df
    .withColumn("rn", F.row_number().over(cust_window))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .withColumn("customer_name", F.trim(F.col("customer_name")))
    .withColumn("city", F.trim(F.col("city")))
    .withColumn(
        "email",
        F.when(F.col("email").isNull() | (F.trim(F.col("email")) == ""), F.lit("unknown@domain.com"))
         .otherwise(F.lower(F.trim(F.col("email"))))
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

# Create silver_customers table if not exists & MERGE
spark.sql("""
CREATE TABLE IF NOT EXISTS default.silver_customers (
    customer_id INT,
    customer_name STRING,
    email STRING,
    city STRING,
    updated_at TIMESTAMP,
    ingestion_timestamp TIMESTAMP,
    source_system STRING,
    silver_processed_at TIMESTAMP
) USING DELTA
""")

delta_customers = DeltaTable.forName(spark, "default.silver_customers")

(
    delta_customers.alias("tgt")
    .merge(
        silver_customers_df.alias("src"),
        "tgt.customer_id = src.customer_id"
    )
    .whenMatchedUpdate(
        condition="src.updated_at >= tgt.updated_at",
        set={
            "customer_name": "src.customer_name",
            "email": "src.email",
            "city": "src.city",
            "updated_at": "src.updated_at",
            "ingestion_timestamp": "src.ingestion_timestamp",
            "source_system": "src.source_system",
            "silver_processed_at": "src.silver_processed_at"
        }
    )
    .whenNotMatchedInsertAll()
    .execute()
)

print("Silver Customers MERGE completed.")

# ==========================================
# 2. ORDERS: QUARANTINE BAD DATA + DEDUP + MERGE
# ==========================================
bronze_orders_df = spark.table("default.bronze_orders")

# Flag invalid records (QA validation rules)
is_invalid_cond = (
    F.col("customer_id").isNull() |
    F.col("unit_price").isNull() |
    (F.col("unit_price") <= 0) |
    F.col("quantity").isNull() |
    (F.col("quantity") <= 0)
)

quarantine_orders_df = (
    bronze_orders_df
    .filter(is_invalid_cond)
    .withColumn(
        "quarantine_reason",
        F.when(F.col("customer_id").isNull(), F.lit("NULL_CUSTOMER_ID"))
         .when(F.col("unit_price") <= 0, F.lit("NON_POSITIVE_UNIT_PRICE"))
         .otherwise(F.lit("INVALID_ORDER_FIELDS"))
    )
    .withColumn("quarantined_at", F.current_timestamp())
)

# Write quarantined records (avoiding duplicate quarantine entries on re-run)
quarantine_orders_df.write.format("delta").mode("overwrite").saveAsTable("default.quarantine_orders")

# Valid orders: deduplicate by order_id keeping latest updated_at
order_window = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())

silver_orders_df = (
    bronze_orders_df
    .filter(~is_invalid_cond)
    .withColumn("rn", F.row_number().over(order_window))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .withColumn("product_name", F.trim(F.col("product_name")))
    .withColumn("order_status", F.upper(F.trim(F.col("order_status"))))
    .withColumn("order_total", (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)"))
    .withColumn("silver_processed_at", F.current_timestamp())
)

spark.sql("""
CREATE TABLE IF NOT EXISTS default.silver_orders (
    order_id INT,
    customer_id INT,
    product_name STRING,
    quantity INT,
    unit_price DECIMAL(10,2),
    order_status STRING,
    updated_at TIMESTAMP,
    ingestion_timestamp TIMESTAMP,
    source_system STRING,
    order_total DECIMAL(12,2),
    silver_processed_at TIMESTAMP
) USING DELTA
""")

delta_orders = DeltaTable.forName(spark, "default.silver_orders")

(
    delta_orders.alias("tgt")
    .merge(
        silver_orders_df.alias("src"),
        "tgt.order_id = src.order_id"
    )
    .whenMatchedUpdate(
        condition="src.updated_at >= tgt.updated_at",
        set={
            "customer_id": "src.customer_id",
            "product_name": "src.product_name",
            "quantity": "src.quantity",
            "unit_price": "src.unit_price",
            "order_status": "src.order_status",
            "updated_at": "src.updated_at",
            "ingestion_timestamp": "src.ingestion_timestamp",
            "source_system": "src.source_system",
            "order_total": "src.order_total",
            "silver_processed_at": "src.silver_processed_at"
        }
    )
    .whenNotMatchedInsertAll()
    .execute()
)

print("Silver Orders MERGE & Quarantine completed.")










# Silver Customers MERGE completed.
# Silver Orders MERGE & Quarantine completed.


print("--- SILVER CUSTOMERS ---")
display(spark.table("default.silver_customers"))

print("--- SILVER ORDERS (Clean + Deduped) ---")
display(spark.table("default.silver_orders"))

print("--- QUARANTINE ORDERS (Bad Data Caught) ---")
display(spark.table("default.quarantine_orders"))



--- SILVER CUSTOMERS ---
customer_id	customer_name	email	city	updated_at	ingestion_timestamp	source_system	silver_processed_at
101	Ravi Kumar	ravi.k@example.com	Mumbai	2026-12-02T09:30:00.000Z	2026-12-03T18:29:41.305Z	neon_postgres	2026-12-03T18:32:00.108Z
102	Sneha Reddy	sneha.r@example.com	Bengaluru	2026-12-01T10:15:00.000Z	2026-12-03T18:08:35.413Z	neon_postgres	2026-12-03T18:32:00.108Z
103	Arjun Nair	unknown@domain.com	Chennai	2026-12-01T11:00:00.000Z	2026-12-03T18:08:35.413Z	neon_postgres	2026-12-03T18:32:00.108Z
104	Priya Sharma	priya.s@example.com	Pune	2026-12-01T12:00:00.000Z	2026-12-03T18:08:35.413Z	neon_postgres	2026-12-03T18:32:00.108Z
105	Karthik Rao	karthik.rao@example.com	Hyderabad	2026-12-02T09:00:00.000Z	2026-12-03T18:29:41.305Z	neon_postgres	2026-12-03T18:32:00.108Z
--- SILVER ORDERS (Clean + Deduped) ---
order_id	customer_id	product_name	quantity	unit_price	order_status	updated_at	ingestion_timestamp	source_system	order_total	silver_processed_at
5001	101	Wireless Mouse	2	799.00	DELIVERED	2026-12-01T10:05:00.000Z	2026-12-03T18:08:45.705Z	neon_postgres	1598.00	2026-12-03T18:32:06.488Z
5002	102	Mechanical Keyboard	1	3499.00	DELIVERED	2026-12-02T10:30:00.000Z	2026-12-03T18:29:46.580Z	neon_postgres	3499.00	2026-12-03T18:32:06.488Z
5003	103	USB-C Hub	1	1299.00	PLACED	2026-12-01T11:10:00.000Z	2026-12-03T18:08:45.705Z	neon_postgres	1299.00	2026-12-03T18:32:06.488Z
5006	105	27-inch Monitor	1	14500.00	PLACED	2026-12-02T09:15:00.000Z	2026-12-03T18:29:46.580Z	neon_postgres	14500.00	2026-12-03T18:32:06.488Z
5007	101	Webcam HD	1	2499.00	SHIPPED	2026-12-02T10:00:00.000Z	2026-12-03T18:29:46.580Z	neon_postgres	2499.00	2026-12-03T18:32:06.488Z

