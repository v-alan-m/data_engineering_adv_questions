# ADR-010: Adopt Sovereign Regional Data Mesh & Write-Audit-Publish (WAP) Blue/Green Federation

* **Status:** Accepted
* **Date:** 2026-12-14
* **Target Role Level:** Senior / Staff Data Engineer (7–10+ Years)
* **File Path:** `/adrs/010-sovereign-multi-region-data-mesh.md`

---

## Context & Scale Math
* **Business Context:** A global EV-charging and mobility network operates across three sovereign regulatory regions: **EU-North (Stockholm/Copenhagen)**, **US-East (Virginia)**, and **AP-Southeast (Singapore)**. Under strict regional data sovereignty laws (EU GDPR + Singapore PDPA), raw driver telemetry and billing events must **never cross regional borders in unaggregated form**, while global executive leadership and fleet-planning teams require a unified **Global Fleet KPI Mesh** (`total_kwh_charged`, `station_uptime_pct`, `gross_revenue_eur`) plus zero-downtime historical metric backfills whenever domain teams upgrade Gold business formulas.
* **Team Size & Operational Capacity:** 12 federated domain data engineers across 3 autonomous product domains (`Charging Sessions`, `Grid Telemetry`, `Billing & Settlements`) plus a 3-person central Platform Governance team.
* **Read / Write SLAs:**
  * *Write SLA (Global KPI Freshness):* Cross-region aggregated KPIs queryable in the Global Hub within **`<= 15 minutes`** of real-world charging events.
  * *Read SLA (Global Executive Dashboards):* **`p95 < 2 seconds`** query latency with **zero read downtime or partial metrics** during multi-year formula backfills.
* **Budget & Sovereignty Constraints:**
  * **Hard Regulatory Boundary:** Zero raw PII or granular vehicle identifiers (`vehicle_vin`, `driver_id`, `gps_coords`) may leave their home region's object store. Only **k-anonymized (`k >= 50` distinct vehicles), regional-grain aggregates** (`region`, `station_cluster_id`, `hour_bucket_utc`) may replicate globally.
  * **Zero Centralized ETL Bottlenecks:** Domains must own and deploy their own versioned Iceberg data products independently.
* **Data Volume, Replication Reduction & Backfill Math:**
  * *Regional Raw Event Rates:* `EU-North` (`3,200 events/sec` = `~276.5M/day`), `US-East` (`4,500 events/sec` = `~388.8M/day`), `AP-Southeast` (`1,800 events/sec` = `~155.5M/day`) -> **`9,500 events/sec` global** (`~820.8M events/day`; **`~492.5 GB/day`** raw JSON at `600 Bytes/event`; `~95 TB` compressed Parquet per region / `~285 TB` globally).
  * *Sovereign Aggregate Replication Bandwidth:* Rolling up 15-minute metrics across `12,000` global charging station clusters produces `12,000 * 96` = `1,152,000 aggregate rows/day` at `~200 Bytes/row` = **`230.4 MB/day`** uncompressed (**`~45 MB/day`** Parquet / `~520 Bytes/sec` WAN traffic)—a **`> 10,000x` cross-region bandwidth reduction** while enforcing `k >= 50` privacy.
  * *Zero-Downtime 2-Year Backfill Swap:* Recomputing `730 days` of hourly cluster metrics (`730 * 24 * 12,000 = 210.24M rows` = `~8.4 GB` Parquet) inside a shadow table (`gold_fleet_kpis_v2`) completes in **`< 4 minutes`** on a 16-vCPU Spark/DuckDB worker, followed by an atomic catalog view/branch pointer swap in **`< 50 ms`**.

---

## Decision
Implement a **Sovereign Data Mesh + Write-Audit-Publish (WAP) Blue/Green Federation Architecture**:
1. **Autonomous Regional Data Planes (`EU-North`, `US-East`, `AP-Southeast`):** Deploy isolated **Kafka + Flink/Spark + Apache Iceberg** stacks inside each regional cloud boundary. Raw Bronze and Silver tables remain strictly inside regional VPCs.
2. **Sovereign K-Anonymized Outbox Gate:** Each domain publishes a **Federated Gold Data Product** (`gold_domain_hourly_rollup`) filtered through a deterministic **Sovereignty & Privacy Gate** that strips all VIN/driver identifiers, pseudonymizes cluster IDs with a regional salt, suppresses any station-cluster bucket with `distinct_vehicles < 50` (rolling low-density stations into a regional `SUPPRESSED-POOL` bucket), stamps every financial metric with an immutable hourly ECB FX rate version (`fx_rate_version`), and replicates *only* compliant aggregate Parquet partitions to the Global Hub.
3. **Write-Audit-Publish (WAP) & Shadow Blue/Green Backfills:** Domain pipelines write incremental batches to an isolated **Iceberg WAP branch (`audit_branch`)**, execute automated data quality contracts (continuity, non-negative kWh/revenue, FX version presence, `k >= 50` enforcement), and fast-forward `main` atomically only upon passing. Multi-year formula upgrades materialize into a versioned shadow table (`_v2`) and cut over atomically via semantic view repointing.

---

## Alternatives Considered & Rejected
1. **Centralized Global Lakehouse with Row-Level Access Control (RBAC):**
   * *Why Rejected:* Violates hard EU GDPR and Singapore PDPA data residency mandates; replicating raw EU driver GPS/VIN records into a US-East object store constitutes an unlawful cross-border transfer regardless of IAM policies.
2. **Live Cross-Region Federated SQL Queries (Trino Querying Raw Regional Tables Over WAN):**
   * *Why Rejected:* Cross-continental WAN round trips (`120–220 ms` RTT) cause high tail latency, break global dashboards during single-region network partitions, and risk leaking unaggregated rows across regional boundaries during distributed shuffle stages.
3. **In-Place `TRUNCATE` / `UPDATE` During Multi-Year Historical Backfills:**
   * *Why Rejected:* Exposes incomplete or inconsistent KPIs to executive dashboards during backfill execution and eliminates instant rollback capability if a new business formula introduces a regression.

---

## Consequences & Trade-offs
* **What Gets Better:**
  * Guarantees statutory data residency compliance across EU, US, and APAC while delivering **`< 15 minute`** global KPI visibility and **`0 ms` downtime** during multi-year formula upgrades.
  * Isolates regional outages—each region continues ingesting and serving local operational dashboards independently if WAN links degrade.
* **What Gets Harder:**
  * Triples regional infrastructure footprint (3 regional data/control planes instead of 1) and intentionally coarsens low-traffic station granularity (`k < 50` suppression) in global executive rollups.
  * Requires strict federated contract versioning and FX rate version stamping across autonomous domain teams.

---

## Failure & Recovery Plan
* **Regional WAN Partition (Split-Brain Resilience):** If `AP-Southeast` loses WAN connectivity to the Global Hub for 6 hours, local ingestion and WAP publishing continue uninterrupted; upon WAN recovery, the asynchronous outbox worker drains backlog partitions idempotently (`MERGE` on `(region, station_cluster_id, hour_bucket_utc)`) and updates a `region_freshness_watermark` table so global dashboards display an explicit lag banner rather than silent undercounts.
* **Instant Blue/Green Backfill Rollback:** Retain the previous Blue table (`_v1`) and Iceberg snapshots for `14 days` post-cutover; rolling back a defective Gold metric release requires only a `< 1 second` semantic view pointer revert.
