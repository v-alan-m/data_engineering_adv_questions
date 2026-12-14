# ADR-001: Adopt Hive-Partitioned Apache Parquet (ZSTD) over Raw JSON on Object Storage

* **Status:** Accepted
* **Date:** 2026-12-14
* **Target Role Level:** Entry-Level Data Engineer (0–2 Years)
* **File Path:** `/adrs/001-raw-log-ingestion-storage-format.md`

---

## Context & Scale Math
* **Business Context:** An e-commerce startup emits raw JSON clickstream logs from web servers into an object store (S3/MinIO) every hour. Analysts query raw JSON directly via DuckDB/Athena, causing slow dashboard loads and excessive I/O scan overhead.
* **Team Size & Operational Capacity:** 2 generalist engineers (no dedicated platform/infra team; zero operational bandwidth for managing database clusters).
* **Read / Write SLAs:**
  * *Write SLA:* Hourly micro-batches (end-to-end latency up to `60 minutes` is acceptable).
  * *Read SLA:* Interactive BI dashboard queries (`p95 < 3 seconds`) filtering by `event_date` and aggregating 2 of 25 columns (`user_id`, `page_url`).
* **Budget & Hardware Constraints:**
  * `$0` budget for managed cloud data warehouses (must use open-source tools + low-cost object storage).
  * Single-node transformation worker capped at `4 GB RAM` max.
* **Data Volume & Compression Math:**
  * *Daily Event Rate:* `20,000,000 events/day` (`~231.5 events/sec` average) at `500 Bytes` raw JSON = **`10.0 GB/day`** (`~417 MB/hour`).
  * *Annual Raw Storage (365 days):* `10.0 GB/day * 365 = 3.65 TB/year`.
  * *Optimized Storage (Parquet + ZSTD at ~5:1 compression):* `3.65 TB / 5` = **`~730 GB/year`** (`~2.0 GB/day`, `~83 MB/hour`).
  * *Columnar Pruning I/O Savings:* Reading 2 of 25 columns eliminates `~90%` of column I/O on top of compression—dropping a single-day scan from **`10.0 GB`** (raw JSON) down to **`~160 MB`** (column-pruned Parquet).

---

## Decision
Convert hourly raw NDJSON drops into **Hive-partitioned Apache Parquet files** (`event_date=YYYY-MM-DD/events_hour_HH.parquet`) compressed with **ZSTD** and dictionary encoding enabled, executed via streaming/chunked Python batch reads (`16 MB` record batches in `PyArrow`) to guarantee bounded memory usage well below the `4 GB RAM` ceiling.

---

## Alternatives Considered & Rejected
1. **Keep Raw JSON with Gzip Compression (`*.json.gz`):**
   * *Why Rejected:* Gzip is row-oriented and non-splittable; analytical engines must still decompress and parse all 25 JSON keys per row even when querying only 2 columns, failing the `< 3s` dashboard read SLA.
2. **Load Raw Logs into Single-Node PostgreSQL:**
   * *Why Rejected:* Ingesting `7.3 billion rows/year` (`3.65 TB` raw) into row-oriented Postgres causes severe B-tree index bloat, slow full-table analytical scans, and violates both the `4 GB RAM` worker cap and low operational overhead constraint.
3. **Partition by `event_hour` or `user_id`:**
   * *Why Rejected:* Hourly partitioning generates `8,760` small `~83 MB` files/year (increasing object-store `LIST/GET` metadata overhead), while partitioning by `user_id` triggers catastrophic partition explosion (millions of tiny files). Daily partitioning yields clean `~2.0 GB/day` partitions.

---

## Consequences & Trade-offs
* **What Gets Better:**
  * Reduces object storage footprint by **`~80%`** (`3.65 TB` -> `730 GB/year`) and query scan I/O by **`> 95%`**.
  * Keeps memory consumption strictly flat (`< 150 MB` RSS) via streaming `16 MB` chunk reads, eliminating OOM crashes on `4 GB` containers.
* **What Gets Harder:**
  * Parquet files are immutable; correcting late or malformed records requires overwriting the hourly file rather than running in-place `UPDATE`s.
  * Upstream schema changes (new or re-typed JSON fields) require explicit schema enforcement and casting during the JSON-to-Parquet conversion step.

---

## Failure & Recovery Plan
* **Atomic Staging Commit:** Write Parquet output to a temporary staging key (`events_hour_HH.parquet.tmp`) and perform an atomic rename (`replace`) to the final path only after the `ParquetWriter` closes cleanly and flushes footer metadata.
* **Idempotent Re-Runs:** Because each hourly batch writes to a deterministic filename (`events_hour_HH.parquet`), re-running a failed or interrupted job safely overwrites any partial state without creating duplicate rows.
