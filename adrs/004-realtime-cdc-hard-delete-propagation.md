# ADR-004: Adopt Log-Based CDC (Debezium + Kafka) & LSN-Ordered Merge-on-Read in Apache Iceberg

* **Status:** Accepted
* **Date:** 2026-12-14
* **Target Role Level:** Mid-Level Data Engineer (2–5 Years)
* **File Path:** `/adrs/004-realtime-cdc-hard-delete-propagation.md`

---

## Context & Scale Math
* **Business Context:** A fintech lending platform runs its core loan-origination database on PostgreSQL. Risk and compliance teams require near-real-time visibility into loan application status changes—including physical `DELETE` statements executed for GDPR erasure—without degrading primary OLTP transaction throughput.
* **Team Size & Operational Capacity:** 5 data platform engineers comfortable operating Kafka Connect and micro-batch Lakehouse pipelines, supporting 20+ risk analysts and compliance officers.
* **Read / Write SLAs:**
  * *Write SLA:* End-to-end replication lag **`<= 5 minutes`** (`p99`) from PostgreSQL commit to queryable Iceberg table.
  * *Read SLA:* Point lookups and compliance status queries completing in `< 3 seconds` without read amplification stalls.
* **Budget & Infrastructure Constraints:**
  * Primary PostgreSQL CPU overhead from data extraction must remain **`< 5%`**.
  * Open-source stack (**Debezium**, **Apache Kafka**, **Apache Iceberg** on S3/MinIO).
* **Data Volume & Throughput Math:**
  * *Base Table Size:* `50,000,000` rows at `600 Bytes/row` = **`30.0 GB`** raw (`~8–10 GB` Parquet/ZSTD).
  * *Steady-State CDC Rate:* `300 writes/sec` (`60% INSERT`, `35% UPDATE`, `5% DELETE`) = **`25,920,000 CDC events/day`**. Including Debezium envelope metadata (`before`, `after`, `source.lsn`, `op` ≈ `1.2 KB/event`), daily Kafka log volume is **`~31.1 GB/day`**.
  * *Peak Burst (End-of-Month):* `2,500 writes/sec` for 30 minutes = **`3.0 MB/sec`** (`~540 MB` burst; `300,000` events per 2-minute micro-batch).
  * *WAL Disk Buffer Math:* At `3.0 MB/sec` peak WAL generation, a 4-hour downstream outage accumulates `3.0 MB/s * 14,400s` = **`~43.2 GB`** of unconsumed PostgreSQL WAL segments.

---

## Decision
Deploy **log-based Change Data Capture (Debezium + PostgreSQL Logical Replication)** publishing to **Apache Kafka** (partitioned strictly by primary key `loan_id`), consumed by a **2-minute micro-batch writer** executing **LSN-ordered `MERGE INTO` (Upsert + Physical Delete)** against an **Apache Iceberg** table configured with **Merge-on-Read (`merge-on-read`)** delete files.

---

## Alternatives Considered & Rejected
1. **JDBC Timestamp Polling (`WHERE updated_at > last_poll` every 2 minutes):**
   * *Why Rejected:* Violates two hard constraints: (a) physical `DELETE` statements vanish without a row trace, breaking GDPR compliance, and (b) scanning/indexing a `50M`-row OLTP table every 120 seconds risks exceeding the `< 5%` PostgreSQL CPU ceiling during end-of-month bursts.
2. **Copy-on-Write (`copy-on-write`) Iceberg Mode at 2-Minute Cadence:**
   * *Why Rejected:* Rewriting entire `256 MB` Parquet data files every 2 minutes to apply scattered row mutations causes severe write amplification, causing micro-batches to exceed the `5-minute` latency SLA during `2,500 writes/sec` peaks.
3. **Round-Robin Kafka Partitioning Without LSN Ordering:**
   * *Why Rejected:* Allows an `INSERT` and a subsequent `UPDATE`/`DELETE` for the same `loan_id` to land on separate partitions and apply out of order during broker failovers. Partitioning by `hash(loan_id)` + ordering by Postgres Log Sequence Number (`source.lsn`) enforces deterministic state convergence.

---

## Consequences & Trade-offs
* **What Gets Better:**
  * Keeps primary PostgreSQL extraction overhead under **`2–3%` CPU** via sequential WAL streaming while capturing 100% of hard `DELETE`s within `2–3 minutes`.
  * Eliminates micro-batch write stalls via lightweight Iceberg Merge-on-Read delete files.
* **What Gets Harder:**
  * Requires active SRE/platform monitoring on PostgreSQL replication slot lag (`pg_replication_slots`) so a stalled consumer cannot fill primary OLTP disk space.
  * Requires scheduling asynchronous hourly/nightly Iceberg compaction (`rewrite_data_files` + `rewrite_position_delete_files`) so accumulated delete files do not degrade analytical read latency.

---

## Failure & Recovery Plan
* **PostgreSQL WAL Disk Circuit-Breaker:** Configure `max_slot_wal_keep_size = 50GB` on PostgreSQL. If Kafka/Debezium stalls beyond `50 GB`, PostgreSQL drops the slot automatically to protect OLTP availability, and recovery executes Debezium's **incremental chunked snapshotting** (`SELECT ... WHERE loan_id BETWEEN x AND y`) without locking tables.
* **At-Least-Once Idempotent Sink Commits:** Commit Kafka consumer offsets *only after* the Iceberg `MERGE INTO` transaction succeeds; incoming events are applied only when `incoming.lsn > target.last_applied_lsn`, making replay after worker crashes completely idempotent.
