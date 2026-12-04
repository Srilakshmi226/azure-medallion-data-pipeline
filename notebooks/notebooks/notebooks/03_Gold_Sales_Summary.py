from pyspark.sql import functions as F

# ==========================================
# 1. READ SILVER TABLES
# ==========================================
silver_orders_df = spark.table("default.silver_orders")
silver_customers_df = spark.table("default.silver_customers")

# ==========================================
# 2. JOIN & AGGREGATE BUSINESS METRICS
# ==========================================
# Left join orders with customers so orders never get dropped even if a customer is missing
enriched_orders_df = (
    silver_orders_df.alias("o")
    .join(
        silver_customers_df.alias("c"),
        F.col("o.customer_id") == F.col("c.customer_id"),
        "left"
    )
    .select(
        F.col("o.order_id"),
        F.col("o.customer_id"),
        F.coalesce(F.col("c.customer_name"), F.lit("Unknown Customer")).alias("customer_name"),
        F.coalesce(F.col("c.city"), F.lit("Unknown City")).alias("city"),
        F.col("o.product_name"),
        F.col("o.quantity"),
        F.col("o.unit_price"),
        F.col("o.order_total"),
        F.col("o.order_status"),
        F.col("o.updated_at")
    )
)

gold_sales_summary_df = (
    enriched_orders_df
    .groupBy("city", "product_name", "order_status")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").alias("total_units_sold"),
        F.sum("order_total").cast("decimal(14,2)").alias("gross_revenue")
    )
    .withColumn("gold_updated_at", F.current_timestamp())
    .orderBy(F.desc("gross_revenue"))
)

# ==========================================
# 3. WRITE TO GOLD DELTA TABLE
# ==========================================
(
    gold_sales_summary_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("default.gold_sales_summary")
)

print("Gold Sales Summary table created/updated successfully.")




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
--- QUARANTINE ORDERS (Bad Data Caught) ---
order_id	customer_id	product_name	quantity	unit_price	order_status	updated_at	ingestion_timestamp	source_system	quarantine_reason	quarantined_at
5004	104	Laptop Stand	1	-450.00	PLACED	2026-12-01T12:20:00.000Z	2026-12-03T18:08:45.705Z	neon_postgres	NON_POSITIVE_UNIT_PRICE	2026-12-03T18:32:04.732Z
5005	null	Monitor Arm	1	2100.00	PLACED	2026-12-01T13:00:00.000Z	2026-12-03T18:08:45.705Z	neon_postgres	NULL_CUSTOMER_ID	2026-12-03T18:32:04.732Z
