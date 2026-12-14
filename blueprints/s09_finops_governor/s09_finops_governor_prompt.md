### 🔍 Meta-Prompt for Higher-Reasoning Model Audit
> **System Instruction:** Act as a Principal Data Architect and Staff Data Engineering Interviewer at a top-tier tech company. Critically audit the data engineering architecture scenario, scale math, Python OOP reference blueprint, and Architecture Decision Record (ADR) below. Identify any subtle edge cases, flawed assumptions in storage/throughput calculations, anti-patterns in the Python OOP design, or missing failure modes. Provide an upgraded, production-hardened version of the ADR and code if any improvements can be made.

---

# Scenario 9 of 10 [Senior Level]: FinOps Query Cost Governance, Partition Pruning & Multi-Tenant Warehouse Isolation

## 1. The Prompt & Constraints
* **Role Target:** Senior Data Engineer (5–8+ Years)
* **Business Context:** A B2B SaaS analytics platform hosts multi-tenant telemetry for `4,500` enterprise customers inside a shared analytical warehouse (**Apache Iceberg** queried via Trino/DuckDB + Snowflake/BigQuery-style compute pools). Over the last quarter, monthly cloud compute spend jumped by **240%** (`$42,000/month` -> `$143,000/month`) because:
  1. Ad-hoc BI analysts and automated customer-facing dashboards run unpartitioned `SELECT *` queries scanning full multi-year tables.
  2. Three "noisy-neighbor" enterprise tenants (`0.07%` of customers) generate **58% of all rows**, starving smaller tenants of query slots during peak European business hours (`08:00–17:00 CET`).
* **Scale & Volume:**
  * Total telemetry fact table (`fact_tenant_events`): `90,000,000,000` rows (`90 Billion` rows across 3 years; `~18 TB` compressed Parquet across `140,000` files).
  * Daily ingestion: `110,000,000` new rows/day (`~22 GB/day` Parquet).
  * Query workload: `65,000` analytical queries/day (`~85%` filter on `tenant_id` AND `event_date` within the last `30 days`; `15%` are unbounded cross-tenant internal ops queries).
* **Constraints:**
  * **Cost Reduction Target:** Cut monthly compute scan volume and spend by **>= 65%** within 30 days without breaking existing customer dashboard SQL syntax.
  * **Tenant Latency SLA:** Standard SMB tenants (`99.9%` of customers) must experience `p95 < 1.5 seconds` dashboard query latency even while mega-tenants run heavy exports.
  * **Avoid Small-File Explosion:** Partitioning directly by `tenant_id` (`4,500` tenants * `1,095` days = `4.92 million` partitions) is strictly prohibited.

---

## 2. Back-of-the-Envelope Scale Math
* **Unoptimized Scan Cost (Current State):**
  * Average unpruned query scans `~600 GB` of Parquet columns/metadata; across `65,000` queries/day, daily data scanned reaches `~39 PB/day` (plus massive object-store `GET` request amplification on `140,000` files).
* **Why Naive `(tenant_id, event_date)` Partitioning Fails:**
  * `4,500 tenants * 1,095 days = 4,927,500 partitions`.
  * Total table size (`18 TB`) / `4.92M partitions` = **~3.65 MB average file size** (and `< 50 KB` for small tenants)—causing catastrophic Iceberg manifest bloat (`> 500 MB` metadata reads per query) and S3 API throttling.
* **Hidden Partitioning + Z-Order / Sort Clustering Math (`days(event_ts)` + `bucket(16, tenant_id)`):**
  * Partitioning by `days(event_ts)` (`1,095` partitions) + `bucket(16, tenant_id)` (`16` hash buckets) creates at most `1,095 * 16 = 17,520` partitions (`~1.02 GB` per partition -> `2` to `4` optimal `256–512 MB` Parquet files per partition).
  * **Data Skipping Reduction:** A typical customer dashboard filtering `WHERE tenant_id = 'acme' AND event_date >= CURRENT_DATE - 7` prunes `99.3%` of date partitions (`7 / 1,095`) and `93.75%` of buckets (`1 / 16`), PLUS Parquet row-group min/max statistics (`Z-ORDER` / sorted by `(tenant_id, event_ts)`) skip `~90%` of row groups inside the remaining bucket.
  * Total scan per query drops from `18 TB` (or `600 GB`) down to **~15–40 MB** (`> 99.9%` I/O reduction).
* **Noisy-Neighbor Isolation Math:**
  * Moving the top `3` mega-tenants (`58%` of volume = `~10.4 TB`) to dedicated `tenant_tier = 'DEDICATED'` partitions/compute pools isolates `100%` of their heavy export scans from the shared SMB cluster (`4,497` tenants sharing `~7.6 TB`).

---

## 3. Model Answer: Architecture Decision Record (ADR-009)
* **Status:** Accepted
* **Decision:** Implement a **Four-Pillar FinOps & Physical Layout Optimization Architecture**:
  1. **Iceberg Hidden Partitioning (`days(event_ts)`, `bucket(16, tenant_id)`):** Avoids the `4.9M` small-file trap while giving `16x` bucket pruning on `tenant_id` without requiring customers to rewrite SQL queries (`WHERE event_ts BETWEEN ... AND tenant_id = ...` triggers pruning automatically).
  2. **Intra-Partition Sorting (`SORT BY tenant_id, event_ts`) + Asynchronous Compaction:** Compact daily ingestion files into target `256 MB–512 MB` Parquet files sorted by `tenant_id`, maximizing Parquet column-chunk min/max pruning (`row-group skipping`) inside each hash bucket.
  3. **Tiered Noisy-Neighbor Isolation (`Tiered Compute Routing`):** Route queries for the top `0.1%` mega-tenants (`> 1B rows/month`) to a dedicated, auto-suspending high-memory compute pool and dedicated Iceberg partition prefix, while keeping the remaining `4,497` SMB tenants on a fast, low-concurrency shared pool (`p95 < 1.5s`).
  4. **Query Cost Guardrails & Semantic View Layer:** Enforce a pre-execution query cost governor (via `EXPLAIN` / Iceberg manifest scan estimator) that rejects interactive queries scanning `> 50 GB` or lacking a `tenant_id` / `event_ts` predicate unless routed to an asynchronous batch queue.
* **Alternatives Considered & Rejected:**
  1. *Partition Strictly by `tenant_id`:* Creates severe file-size skew—mega-tenants generate thousands of files while 4,000 small tenants produce sub-megabyte files that overwhelm Iceberg catalog metadata and object-store `LIST/GET` limits.
  2. *Materialize Per-Tenant Summary Tables for Every Customer:* Maintaining `4,500 * 10 = 45,000` separate tables explodes catalog overhead and complicates schema migrations; instead, keep one unified Iceberg table with hidden bucket partitioning and materialize only top-level daily rollups (`agg_tenant_daily_metrics`).
  3. *Throw Larger Compute Clusters at the Problem (Vertical Auto-Scaling):* Increases peak concurrency slightly but directly worsens the `240%` cost overrun without addressing unpruned `18 TB` table scans.
* **Trade-offs & Consequences:**
  * *Gain:* `~75%` reduction in monthly cloud compute spend, deterministic `p95 < 1.5s` latency for SMB customers, and elimination of noisy-neighbor starvation.
  * *Loss:* Requires running nightly asynchronous Iceberg `rewrite_data_files` (bin-packing + sort compaction) jobs—which adds a predictable, bounded `~8%` background compute cost—and requires maintaining a dynamic tenant-tier routing table as SMB customers grow into mega-tenants.
* **Failure & Recovery Plan:**
  * **Compaction Job Failure:** Because Iceberg snapshots are atomic and isolated via optimistic concurrency control, if a nightly compaction job fails or hits a spot-instance preemption, queries seamlessly continue reading the uncompacted files with zero downtime until the next scheduled compaction window.
  * **Query Governor Bypass for Incident Response:** Provide an emergency `/*+ BYPASS_COST_GOVERNOR */` SQL hint restricted to on-call SRE/Data Engineering roles so production incident investigations are never blocked by scan limits.
