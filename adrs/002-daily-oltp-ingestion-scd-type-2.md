# ADR-002: Adopt Incremental Watermark Extraction & SCD Type 2 Dimension Modeling in DuckDB

* **Status:** Accepted
* **Date:** 2026-12-14
* **Target Role Level:** Entry-Level Data Engineer (0–2 Years)
* **File Path:** `/adrs/002-daily-oltp-ingestion-scd-type-2.md`

---

## Context & Scale Math
* **Business Context:** A subscription SaaS company runs its production application on PostgreSQL. Finance and BI teams need an accurate historical record of customer subscription tier transitions (`Free`, `Pro`, `Enterprise`) to calculate point-in-time Monthly Recurring Revenue (MRR) after upgrades or downgrades.
* **Team Size & Operational Capacity:** 2 data/analytics engineers managing nightly batch ELT pipelines (zero dedicated infrastructure/Kafka SRE support).
* **Read / Write SLAs:**
  * *Write SLA:* Nightly batch extraction restricted strictly to a **30-minute read-replica maintenance window** (`02:00–02:30 UTC`).
  * *Read SLA:* BI point-in-time (`AS OF`) analytical joins completing in `< 2 seconds` over 5 years of historical subscription history.
* **Budget & Tooling Constraints:**
  * `$0` incremental infrastructure spend; no log-mining CDC infrastructure (Debezium/Kafka) permitted. Extraction must rely on SQL watermark polling (`updated_at`) into an embedded **DuckDB** analytical warehouse.
* **Data Volume & Growth Math:**
  * *Base Customer Table:* `2,000,000` active/historical users at `250 Bytes/row` = **`500 MB`** uncompressed snapshot.
  * *Daily Mutation Rate (2% churn/tier changes):* `40,000 rows/day * 250 Bytes` = **`10 MB/day`** incremental extract.
  * *5-Year SCD Type 2 Cumulative Footprint:* `2,000,000 initial + (40,000 rows/day * 365 * 5)` = **`75,000,000 total rows`** (`~18.75 GB` uncompressed; **`~4.5–6.0 GB`** compressed inside DuckDB).
  * *Window Throughput Margin:* Transferring `10 MB` incremental (or even a `500 MB` emergency full-reload) across a standard `100 Mbps` (`12.5 MB/s`) internal link completes in `< 1 second` (incremental) to `~40 seconds` (full), leaving >29 minutes of safety buffer inside the extraction window.

---

## Decision
Implement an **incremental SQL watermark extraction** (`WHERE updated_at >= last_committed_watermark - INTERVAL '15 minutes'`) paired with an **ACID-transactional Slowly Changing Dimension Type 2 (SCD Type 2)** merge pattern in DuckDB using deterministic surrogate keys (`user_sk`), SHA-256 attribute hashes (`row_hash`), `valid_from`, `valid_to`, and `is_current` flags.

---

## Alternatives Considered & Rejected
1. **Daily Truncate & Reload (SCD Type 1):**
   * *Why Rejected:* Overwrites historical subscription tiers in place, making it impossible for Finance to reconstruct past MRR when customers downgrade or cancel.
2. **Daily Full-Table Snapshots (`snapshot_date` Partitioning):**
   * *Why Rejected:* Storing `2,000,000` rows every day for 5 years generates `3.65 billion rows` (`~912 GB` uncompressed) versus `75 million rows` (`~18.75 GB`) under SCD Type 2—a **~48x storage bloat** for mostly static customer records.
3. **Strict `>` Watermark Without Lookback Overlap:**
   * *Why Rejected:* Vulnerable to silently skipping long-running OLTP transactions whose `updated_at` timestamp was generated before transaction commit. A 15-minute overlap window paired with cryptographic `row_hash` comparison prevents both missed updates and duplicate version rows.

---

## Consequences & Trade-offs
* **What Gets Better:**
  * Cuts 5-year storage footprint by **`~98%`** compared to daily full snapshots while preserving exact point-in-time (`BETWEEN valid_from AND valid_to`) revenue attribution.
  * Places near-zero I/O load on the PostgreSQL read replica (`10 MB/night`).
* **What Gets Harder:**
  * Intra-day tier oscillations (e.g., upgrading and downgrading within the same day) collapse into the end-of-day state observed at `02:00 UTC`.
  * Physical `DELETE` statements on PostgreSQL are invisible to `updated_at` polling; the application team must enforce soft-deletes (`deleted_at` timestamp) on the `users` table.

---

## Failure & Recovery Plan
* **Atomic Transaction & Watermark Commit:** Execute the staging load, expiration `UPDATE` (`is_current = FALSE`), and new-version `INSERT` inside a single DuckDB `BEGIN TRANSACTION ... COMMIT` block. Advance the metadata high-watermark *only* after transaction commit succeeds.
* **Idempotent Re-Runs:** If the job fails mid-run, DuckDB rolls back cleanly and the watermark remains unchanged; re-triggering the DAG automatically re-extracts the exact same window and produces identical surrogate keys and hashes.
