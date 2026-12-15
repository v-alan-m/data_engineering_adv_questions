# ADR-011: Multi-Tenant Warehouse FinOps & Noisy-Neighbor Isolation

* **Status:** Proposed
* **Date:** 2026-12-15
* **Target Role Level:** SENIOR
* **File Path:** `/adrs/011-multi-tenant-warehouse-finops-noisy-neighbor-isolation.md`
* **Drill Session:** `DRILL-20261215-000415-SC-09` (15m timebox)

---

## Context & Scale Math
* **Business Context:** Cut compute scan spend by 65% and isolate 3 mega-tenants generating 58% of all rows.
* **Team Size & Operational Capacity:** 6 platform engineers
* **Read / Write SLAs:** Write: Hourly batch | Read: p95 < 1.5s SMB
* **Reference Stack Hint:** Iceberg Hidden Bucket Partitioning + Query Governor
* **Active Roulette Constraints:**
  * **[C-SOVEREIGN-EU - Data Residency]:** Raw PII rows cannot leave EU-North object storage; only k-anonymized (k>=50) rollups may federate.
  * **[C-WORKER-RAM-4G - Infrastructure]:** Transformation workers are strictly capped at 4 GB RAM per container (OOMKill risk).
* **Data Volume & Back-of-the-Envelope Math:**
  * *Baseline Ingestion:* `110,000,000` events/day (`~1273.1` events/sec) at `450 B` = **`49.5 GB/day`** raw.
  * *Retention Footprint (1095 days):* **`54.2 TB`** raw.
  * *Compressed Storage & State/Shuffle Estimate:* TODO (calculate Parquet compression, checkpoint state, or partition sizes)

---

## Decision
TODO: State your chosen storage format, ingestion pattern, partitioning/indexing key, and compute engine addressing all active constraints.

---

## Alternatives Considered & Rejected
1. **Alternative A:**
   * *Why Rejected:* TODO (tie directly to scale math or an active constraint).
2. **Alternative B:**
   * *Why Rejected:* TODO (tie directly to scale math or an active constraint).

---

## Consequences & Trade-offs
* **What Gets Better:**
  * TODO
* **What Gets Harder:**
  * TODO

---

## Failure & Recovery Plan
* **Primary Failure Mode & Mitigation:** TODO (e.g., OOM, upstream poison pill, WAL lag, or WAN partition).
* **Idempotent Backfill / Replay Strategy:** TODO
