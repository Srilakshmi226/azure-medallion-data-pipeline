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




# Gold Sales Summary table created/updated successfully.



display(spark.table("default.gold_sales_summary"))

city	product_name	order_status	total_orders	total_units_sold	gross_revenue	gold_updated_at
Hyderabad	27-inch Monitor	PLACED	1	1	14500.00	2026-12-03T18:33:31.422Z
Bengaluru	Mechanical Keyboard	DELIVERED	1	1	3499.00	2026-12-03T18:33:31.422Z
Mumbai	Webcam HD	SHIPPED	1	1	2499.00	2026-12-03T18:33:31.422Z
Mumbai	Wireless Mouse	DELIVERED	1	2	1598.00	2026-12-03T18:33:31.422Z
Chennai	USB-C Hub	PLACED	1	1	1299.00	2026-12-03T18:33:31.422Z


