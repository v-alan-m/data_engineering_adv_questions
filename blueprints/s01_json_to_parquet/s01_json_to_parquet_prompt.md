### 🔍 Meta-Prompt for Higher-Reasoning Model Audit
> **System Instruction:** Act as a Principal Data Architect and Staff Data Engineering Interviewer at a top-tier tech company. Critically audit the data engineering architecture scenario, scale math, Python OOP reference blueprint, and Architecture Decision Record (ADR) below. Identify any subtle edge cases, flawed assumptions in storage/throughput calculations, anti-patterns in the Python OOP design, or missing failure modes. Provide an upgraded, production-hardened version of the ADR and code if any improvements can be made.

---

# Scenario 1 of 10 [Entry Level]: Raw Log Ingestion & Storage Format Optimization

## 1. The Prompt & Constraints
* **Role Target:** Entry-Level Data Engineer (0–2 Years)
* **Business Context:** An e-commerce startup emits raw JSON clickstream logs from its web servers into an object store (S3/MinIO) every hour. The analytics team queries these raw JSON files directly using DuckDB/Athena, resulting in slow dashboard loads and high scan costs.
* **Scale & Volume:** 
  * `20,000,000` click events per day.
  * Average raw JSON event size: `500 Bytes`.
  * Retention requirement: `365 days` (1 year).
  * Query pattern: Analysts filter by `event_date` and aggregate `user_id` and `page_url` (2 out of 25 fields).
* **Constraints:**
  * Zero budget for managed warehouses (must use open-source/object storage).
  * Ingestion SLA: Hourly batches (latency up to 60 minutes is acceptable).
  * Single-node worker limit: `4 GB RAM` max for the transformation container.

---

## 2. Back-of-the-Envelope Scale Math
* **Daily Raw Ingestion Volume:**
  \[\text{20,000,000 events/day} \times \text{500 Bytes} = 10,000,000,000 \text{ Bytes/day} \approx \mathbf{10\text{ GB/day}}\text{ (or } \mathbf{9.31\text{ GiB/day}}\text{)}\]
* **Hourly Batch Size:**
  \[\frac{10\text{ GB}}{24\text{ hours}} \approx \mathbf{417\text{ MB/hour}}\text{ (raw JSON)}\]
* **Annual Raw Storage (365 Days):**
  \[10\text{ GB/day} \times 365 = \mathbf{3.65\text{ TB/year}}\]
* **Optimized Storage (Parquet + ZSTD Compression, ~5:1 ratio on repetitive JSON keys):**
  \[\frac{3.65\text{ TB}}{5} \approx \mathbf{730\text{ GB/year}}\text{ (}\approx \mathbf{2\text{ GB/day}}\text{, }\approx \mathbf{83\text{ MB/hour}}\text{)}\]
* **Query Scan Reduction (Columnar Pruning):**
  * Reading 2 of 25 columns reduces I/O by ~90% on top of compression: scanning 1 day drops from **10 GB** (full JSON scan) to **~160 MB** (column-pruned Parquet).

---

## 3. Model Answer: Architecture Decision Record (ADR-001)
* **Status:** Accepted
* **Decision:** Convert hourly raw JSON drops into **Hive-partitioned Apache Parquet files** (`year=YYYY/month=MM/day=DD/`) compressed with **ZSTD**, processed via streaming/chunked Python execution (`PyArrow` / `DuckDB`).
* **Alternatives Considered & Rejected:**
  1. *Keep Raw JSON + Gzip:* Gzip is non-splittable and row-oriented; queries still deserialize all 25 fields even when reading 2 columns.
  2. *Load into PostgreSQL:* At 7.3 billion rows/year (3.65 TB raw), a single-node Postgres instance will suffer index bloat, slow analytical scans, and violate the low-cost constraint.
  3. *Partition by `event_hour` or `user_id`:* Partitioning by `hour` creates \(24 \times 365 = 8,760\) tiny ~83 MB files/year (borderline small-file problem), while partitioning by `user_id` causes catastrophic partition explosion. Daily partitioning yields ~2 GB/day split into clean ~256 MB row-group files.
* **Trade-offs & Consequences:**
  * *Gain:* ~80% storage reduction and >95% query I/O reduction.
  * *Loss:* Parquet is immutable; schema evolution requires explicit type casting/merging during conversion.
* **Failure & Recovery Plan:**
  * Write output files atomically using a temporary prefix (`_staging/`) and rename/move only upon checksum verification.
  * Use deterministic output filenames (`part-{hour}.parquet`) so re-running a failed hourly job overwrites cleanly (**idempotency**).
