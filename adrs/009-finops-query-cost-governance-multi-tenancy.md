# ADR-009: Adopt Iceberg Hidden Bucket Partitioning, Sort Clustering & FinOps Query Governance

* **Status:** Accepted
* **Date:** 2026-12-14
* **Target Role Level:** Senior Data Engineer (5–8+ Years)
* **File Path:** `/adrs/009-finops-query-cost-governance-multi-tenancy.md`

---

## Context & Scale Math
* **Business Context:** A B2B SaaS analytics platform hosts multi-tenant telemetry for `4,500` enterprise customers inside a shared analytical warehouse (**Apache Iceberg** queried via Trino/DuckDB compute pools). Over the past quarter, monthly cloud compute spend surged **240%** (`$42,000/month` -> `$143,000/month`) because ad-hoc BI analysts and customer dashboards run unpruned `SELECT *` queries across multi-year tables, while `3` "noisy-neighbor" mega-tenants (`0.07%` of customers) generate **58% of all rows** and starve SMB customers of query slots during peak European hours (`08:00–17:00 CET`).
* **Team Size & Operational Capacity:** 6 data platform and analytics engineers supporting `4,500` external B2B tenant dashboards and `35` internal analysts/account managers.
* **Read / Write SLAs:**
  * *Read SLA (SMB Tenants — 99.9% of customers):* Dashboard queries must complete in **`p95 < 1.5 seconds`** even while mega-tenants execute heavy analytical exports.
  * *Write SLA:* Hourly micro-batch ingestion with nightly asynchronous compaction completing within a `2-hour` off-peak maintenance window (`01:00–03:00 CET`).
* **Budget & Partitioning Constraints:**
  * **FinOps Target:** Cut monthly cloud compute scan volume and spend by **`>= 65%`** within 30 days without requiring customers to rewrite dashboard SQL queries.
  * **Small-File Guardrail:** Partitioning directly by `tenant_id` (`4,500 tenants * 1,095 days = 4.92M partitions`) is prohibited.
* **Data Volume & Pruning Math:**
  * *Table Footprint (`fact_tenant_events`):* `90,000,000,000` rows across 3 years (`~18.0 TB` compressed Parquet across `140,000` files); daily ingestion is `110,000,000` rows/day (`~22 GB/day`).
  * *Daily Query Workload:* `65,000` queries/day (`~85%` filter by `tenant_id` and `event_date` within the last `30 days`; `15%` are unbounded cross-tenant internal ops queries).
  * *Why Naive `(tenant_id, event_date)` Partitioning Fails:* `4,500 * 1,095 = 4,927,500` partitions yields an average file size of `18 TB / 4.92M` = **`~3.65 MB`** (`< 50 KB` for small tenants), causing catastrophic Iceberg manifest bloat (`> 500 MB` metadata reads/query) and object-store API throttling.
  * *Hidden Partitioning (`days(event_ts)`, `bucket(16, tenant_id)`) + Sort Clustering Math:* Produces at most `1,095 * 16` = **`17,520` partitions** (`~1.02 GB/partition` -> `2–4` optimal `256–512 MB` Parquet files per partition). A standard 7-day customer query prunes `99.3%` of date partitions (`7/1,095`) and `93.75%` of buckets (`1/16`), while intra-partition sorting (`SORT BY tenant_id, event_ts`) skips `~85–90%` of Parquet row groups via min/max statistics—dropping per-query scan volume from `600 GB` down to **`~15–40 MB`** (**`> 99.9%` I/O reduction**).

---

## Decision
Implement a **Four-Pillar FinOps & Physical Layout Optimization Architecture**:
1. **Iceberg Hidden Partitioning (`days(event_ts)`, `bucket(16, tenant_id)`):** Prevents the `4.92M` small-file explosion while providing `16x` hash-bucket pruning on `tenant_id` transparently whenever queries filter on `tenant_id` and `event_ts`.
2. **Intra-Partition Sort Clustering (`SORT BY tenant_id, event_ts`) + Nightly Bin-Packing:** Compact daily files into `256–512 MB` Parquet files sorted by `(tenant_id, event_ts)` to maximize Parquet row-group min/max pruning inside each bucket.
3. **Tiered Noisy-Neighbor Compute & Storage Isolation:** Isolate the top `0.1%` mega-tenants (`> 1B rows/month`, `58%` of total rows) onto a dedicated auto-suspending high-memory compute pool and dedicated Iceberg partition prefix (`tenant_tier = 'DEDICATED'`), protecting the shared SMB cluster (`4,497` tenants) from resource starvation.
4. **Pre-Execution FinOps Query Governor:** Enforce an automated query-plan cost gate before compute allocation that blocks `SELECT *` on wide columnar tables and rejects interactive queries scanning **`> 50 GB`** (routing approved heavy exports to an asynchronous batch queue).

---

## Alternatives Considered & Rejected
1. **Partition Strictly by `tenant_id`:**
   * *Why Rejected:* Creates severe file-size skew—mega-tenants generate thousands of files while `4,000+` SMB tenants emit tiny sub-megabyte files that overwhelm Iceberg catalog metadata and object-store `LIST/GET` request limits.
2. **Materialize Separate Per-Tenant Tables (`4,500` Tables):**
   * *Why Rejected:* Managing `4,500+` physical tables complicates schema migrations, explodes catalog metadata overhead, and breaks cross-tenant internal operational analytics.
3. **Vertical Auto-Scaling of Shared Compute Clusters:**
   * *Why Rejected:* Temporarily masks queue wait times during peak CET business hours while directly worsening the `240%` monthly compute overrun without eliminating unpruned `18 TB` table scans.

---

## Consequences & Trade-offs
* **What Gets Better:**
  * Reduces monthly cloud compute spend by **`~75%`** (surpassing the `65%` target), locks SMB dashboard latency to **`p95 < 1.5s`**, and completely isolates noisy-neighbor workloads.
* **What Gets Harder:**
  * Nightly asynchronous Iceberg `rewrite_data_files` (sort + bin-pack compaction) adds a predictable, bounded `~8%` background compute cost.
  * Requires maintaining a dynamic tenant-tier metadata registry to promote fast-growing SMB customers into the dedicated mega-tenant tier automatically.

---

## Failure & Recovery Plan
* **Atomic Compaction Isolation:** Because Iceberg snapshots are immutable and committed atomically via optimistic concurrency control, if a nightly compaction job fails or is preempted, live customer queries continue reading uncompacted files with zero downtime until the next maintenance window.
* **SRE Incident Override Hint:** Support a role-restricted `/*+ BYPASS_COST_GOVERNOR */` SQL comment hint for on-call engineers so urgent production incident investigations are never blocked by the `50 GB` scan ceiling.
