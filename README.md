# End-to-End Incremental Medallion Data Pipeline (PySpark, Delta Lake & PostgreSQL)

An end-to-end incremental data engineering pipeline implementing the **Medallion Architecture (Bronze → Silver → Gold)** using **PySpark**, **Delta Lake**, and **Cloud PostgreSQL (Neon)**, orchestrated via multi-task workflows and designed for seamless **Azure Data Factory (ADF)** parameterization.

---

## Architecture Overview

```text
[Neon Cloud PostgreSQL]
        │  (JDBC Predicate Pushdown + Watermark Filter)
        ▼
[01_Bronze_Ingestion] ──► Raw Delta Tables + Audit Metadata + Watermark Tracking
        │
        ▼
[02_Silver_Transformation]
   ├──► [Quarantine Delta Table] (Null Keys, Non-Positive Pricing Isolated)
   └──► [Silver Delta Tables] (Window Deduplication + Idempotent Delta MERGE / SCD Type 1)
        │
        ▼
[03_Gold_Sales_Summary] ──► Business KPIs (Revenue & Units by City, Product & Status)


```
## Key Engineering Highlights

1. **Watermark-Based Incremental Ingestion (`01_Bronze_Ingestion.py`)**
   * Tracks `last_watermark` timestamps in a Delta control table (`bronze_watermark`).
   * Uses **JDBC predicate pushdown** (`WHERE updated_at > last_watermark`) to fetch only newly inserted or updated records, minimizing network I/O.
   * Appends raw records with lineage audit columns (`ingestion_timestamp`, `source_system`) and dynamically updates the watermark post-load.

2. **Automated Data Quality & Quarantine Framework (`02_Silver_Transformation.py`)**
   * **Quarantine Routing:** Isolates malformed records (e.g., `NULL` `customer_id`, `unit_price <= 0`) into `quarantine_orders` with explicit `quarantine_reason` tags—preventing downstream pipeline failures while preserving bad records for root-cause analysis.
   * **Deduplication:** Uses PySpark window functions (`ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC)`) to eliminate duplicate source events.
   * **Idempotent Upserts (SCD Type 1):** Uses **Delta Lake `MERGE`** (`whenMatchedUpdate` / `whenNotMatchedInsertAll`) to handle late-arriving updates (such as order status transitions and customer city updates) without creating duplicates.

3. **Business-Ready Gold Layer (`03_Gold_Sales_Summary.py`)**
   * Performs null-safe left joins between Silver fact (`silver_orders`) and dimension (`silver_customers`) tables to compute gross revenue, order counts, and units sold across cities and product lines.

---


4. **Workflow Orchestration**
   * Chained all three stages into a sequential DAG (`Bronze → Silver → Gold`) with task dependencies and serverless execution.

![Databricks Workflow Execution](images/databricks_workflow.png)

---

## Validation & Incremental CDC Test Results

* **Day 1 (Initial Load + Dirty Data Simulation):**
  * Ingested 4 customer records and 6 order records (including exact duplicates, negative pricing, and null foreign keys).
  * Verified that Silver deduplicated `order_id = 5003`, quarantined 2 invalid rows (`5004`, `5005`), and populated 3 clean Gold summary rows.
* **Day 2 (Incremental Updates & New Records):**
  * Simulated new orders (`5006`, `5007`), a new customer (`105`), an order status update (`5002`: `SHIPPED` → `DELIVERED`), and a customer city change (`101`: `Hyderabad` → `Mumbai`).
  * Verified that only changed/new records were pulled via watermark and merged cleanly into Silver and Gold tables without duplication.

---

## Tech Stack
* **Compute & Processing:** Apache Spark (PySpark), Databricks
* **Storage Format:** Delta Lake (ACID Transactions, `MERGE` Upserts)
* **Source Database:** PostgreSQL (Neon Serverless Postgres)
* **Cloud Orchestration Roadmap:** Databricks Jobs & Azure Data Factory (ADF)
