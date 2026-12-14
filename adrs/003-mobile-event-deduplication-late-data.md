# ADR-003: Adopt Event-Time Partitioning & Bounded 72-Hour Lookback MERGE in Apache Iceberg

* **Status:** Accepted
* **Date:** 2026-12-14
* **Target Role Level:** Mid-Level Data Engineer (2–5 Years)
* **File Path:** `/adrs/003-mobile-event-deduplication-late-data.md`

---

## Context & Scale Math
* **Business Context:** A mobile fitness application emits user workout telemetry (`event_id`, `workout_id`, `user_id`, `calories`, `event_ts`, `ingested_ts`). Because users exercise offline in subways and gyms, mobile clients aggressively retry HTTP submissions—causing duplicate event deliveries and late-arriving records delayed by up to `72 hours`.
* **Team Size & Operational Capacity:** 4 data engineers maintaining batch Lakehouse pipelines on Airflow/Dagster (no 24/7 Flink streaming on-call rotation).
* **Read / Write SLAs:**
  * *Write SLA:* Hourly batch ingestion completing in **`< 5 minutes`** per run.
  * *Read SLA:* Exact-once deduplicated partner payout and user engagement queries filtered by `event_date` (event time) completing in `< 4 seconds`.
* **Budget & Infrastructure Constraints:**
  * Open-source Lakehouse stack (**Apache Iceberg** on S3/MinIO); full-table scans on historical partitions during hourly deduplication are strictly prohibited to control compute spend.
* **Data Volume & Blast-Radius Math:**
  * *Raw Ingestion Rate:* `120,000,000 events/day` (`~1,389 events/sec` avg, `~5,000 events/sec` peak) at `400 Bytes/event` = **`48.0 GB/day`** raw (`2.0 GB/hour`, `5,000,000 events/hour`).
  * *Net Unique Volume (After 8% Duplicate Removal):* `110,400,000 unique events/day` (`~44.16 GB/day` raw; **`~9–11 GB/day`** compressed Parquet/ZSTD).
  * *Late-Arrival Distribution:* `95%` arrive within `15 minutes`; `4.8%` arrive within `24 hours`; `0.2%` (`~240,000 events/day`) arrive between `24` and `72 hours` late.
  * *Bounded Merge Touch Window:* Restricting upserts to a rolling `72-hour` watermark touches at most **4 daily partitions** (`D`, `D-1`, `D-2`, `D-3` = `~441.6M rows` / `~40 GB` compressed), and Iceberg manifest min/max pruning narrows rewritten files to **`~1–2 GB/hour`**.

---

## Decision
Partition the Silver **Apache Iceberg** table by **event date (`days(event_ts)`)** rather than ingestion time, and execute hourly **partition-pruned `MERGE INTO` operations** bounded by a rolling **72-hour watermark lookback window**. Route any outlier events arriving older than `72 hours` into a dedicated **Dead-Letter Queue (`dlq_ultra_late_events`)** for monthly reconciliation rather than rewriting cold partitions.

---

## Alternatives Considered & Rejected
1. **Partition by `ingested_date` + `SELECT DISTINCT` at Query Time:**
   * *Why Rejected:* Forces every downstream BI query and partner payout report to scan across multiple days of ingestion partitions and perform expensive global deduplication at read time, breaching the `< 4s` read SLA.
2. **Unbounded Historical `MERGE INTO` Across All Partitions:**
   * *Why Rejected:* Scanning multi-year historical partitions every hour to catch `< 0.01%` ultra-late events blows the `5-minute` hourly pipeline SLA and causes severe metadata and compaction churn.
3. **In-Memory Key-Value Deduplication Store Alone (Redis/RocksDB Without Lakehouse `MERGE`):**
   * *Why Rejected:* Holding 72 hours of `event_id` keys (`~331M keys * 32 Bytes ≈ 10.6 GB RAM`) works as a fast pre-filter, but without an ACID `MERGE` into Iceberg, state loss or batch retries risk silent duplicates or dropped late records.

---

## Consequences & Trade-offs
* **What Gets Better:**
  * Guarantees exact-once analytical counts by `event_date` with bounded `O(4 days)` compute cost per hourly run.
  * Protects cold historical partitions from small-file fragmentation caused by sporadic late mobile syncs.
* **What Gets Harder:**
  * Metrics for dates `D-1`, `D-2`, and `D-3` remain mutable for `72 hours` before freezing ("finalizing"), requiring downstream finance jobs to schedule payout runs after the 72-hour settlement window closes.
  * Requires a lightweight monthly reconciliation workflow to review and process records routed to `dlq_ultra_late_events`.

---

## Failure & Recovery Plan
* **Immutable Bronze Landing Zone:** Persist raw incoming hourly files partitioned by `ingested_hour` (`s3://bronze/workouts/ingested_hour=...`) before running deduplication.
* **Deterministic Idempotent Backfills:** Intra-batch deduplication uses a deterministic tie-breaker (`ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ingested_ts ASC, event_id ASC) = 1`), ensuring that re-running any failed hourly DAG task produces the exact same Silver and DLQ state.
