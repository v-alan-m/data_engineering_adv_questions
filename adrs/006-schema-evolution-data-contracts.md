# ADR-006: Adopt Shift-Left CI Schema Contracts & Runtime Quarantine Routing for Upstream Event Streams

* **Status:** Accepted
* **Date:** 2026-12-14
* **Target Role Level:** Mid-Level Data Engineer (2–5 Years)
* **File Path:** `/adrs/006-schema-evolution-data-contracts.md`

---

## Context & Scale Math
* **Business Context:** A rapidly scaling European logistics platform has `18` autonomous microservice teams publishing JSON shipment events (`order_created`, `parcel_scanned`, `delivered`) to a central event bus. Engineers deploy code `15+` times daily and frequently rename fields (`weight_kg` -> `parcel_weight_kg`), widen/alter types (`postal_code` from `INT` to `STRING` when expanding from Denmark to the UK and Netherlands), or drop fields without warning—breaking nightly dbt models and executive SLA dashboards every week.
* **Team Size & Operational Capacity:** 6 data engineers supporting 18 upstream backend squads (`~120` software engineers) and `35` core analytical tables in an open-source Lakehouse (**Apache Iceberg** + **dbt**).
* **Read / Write SLAs:**
  * *Write SLA:* Zero pipeline halts ("poison pill" resilience)—a breaking schema change in 1 of the 12 topics must **not** stall ingestion for the other 11 topics or drop incoming raw bytes.
  * *Read SLA:* Zero silent data corruption in Silver/Gold Iceberg tables; valid records remain queryable within `15 minutes` of ingestion.
* **Budget & Tooling Constraints:**
  * `$0` proprietary schema registry licensing; must use open-source **JSON Schema / Avro**, Python validation, Git CI/CD checks, and **Apache Iceberg** schema evolution.
* **Data Volume & Validation Overhead Math:**
  * *Daily Event Volume:* `45,000,000 events/day` across `12` topics (`~520 events/sec` avg, `~2,200 events/sec` peak) at `800 Bytes/event` = **`36.0 GB/day`** raw JSON.
  * *Runtime Validation CPU Cost:* Compiled Python/Pydantic schema validation takes `~0.05 ms/event` on 1 vCPU (`~20,000 events/sec` single-core capacity). At `2,200 events/sec` peak across a 4-vCPU worker, validation consumes `2,200 / (4 * 20,000)` = **`~2.75%` CPU overhead**.
  * *Worst-Case Quarantine Burst Sizing:* If a faulty upstream deploy breaks 100% of a high-volume topic (`10M events/day`) for 12 hours before rollback, raw quarantined payloads total `(10,000,000 / 2) * 800 Bytes` = **`4.0 GB`** raw JSON (**`~800 MB`** compressed Parquet/ZSTD).

---

## Decision
Implement a **Two-Tier Shift-Left + Runtime Quarantine Data Contract Architecture**:
1. **CI/CD Contract Gate (Shift-Left):** Store versioned **JSON Schemas** in a central Git contract repository. Upstream microservice PRs execute automated compatibility checks enforcing **`BACKWARD` compatibility** (only nullable/optional field additions pass CI; field renames, drops, and breaking type casts fail the build).
2. **Runtime Schema Router (Bronze -> Silver Gate):** Keep the **Bronze layer schema-on-read** (storing raw JSON strings + metadata headers so zero bytes are lost). During Bronze-to-Silver promotion, validate every record against its active contract:
   * **Additive changes** (new nullable fields) automatically execute `ALTER TABLE ... ADD COLUMN` in **Apache Iceberg** (leveraging Iceberg's immutable integer column IDs).
   * **Breaking changes** (type mismatches, missing required fields) route atomically to a partitioned **`quarantine_events` table** with exact error diagnostics and raw payload preservation, firing an automated alert while valid records continue flowing uninterrupted.

---

## Alternatives Considered & Rejected
1. **Blind Automatic Schema Merging (`mergeSchema = true` on Every Batch):**
   * *Why Rejected:* Causes silent type widening (`INT` + `STRING` -> `STRING`), breaking downstream dbt SQL aggregations and masking upstream regressions until executive financial reports fail.
2. **Hard-Fail Ingestion Consumer on First Invalid Event:**
   * *Why Rejected:* Violates the zero-pipeline-halting constraint; a single malformed payload acts as a "poison pill" that blocks consumer offset commits and stalls all downstream dashboards.
3. **Manual Slack Announcements Before Upstream Deploys:**
   * *Why Rejected:* Cannot enforce type safety reliably across 18 autonomous engineering teams shipping 15+ production releases per day.

---

## Consequences & Trade-offs
* **What Gets Better:**
  * Achieves **100% immunity** to "poison pill" pipeline crashes and zero raw data loss during breaking upstream deploys.
  * Allows non-breaking additive fields to flow into Iceberg automatically without manual data engineering intervention.
* **What Gets Harder:**
  * Requires maintaining a quarantine replay CLI tool to drain `quarantine_events` back into Silver after an upstream rollback or `v2` contract migration, plus initial onboarding support for microservice teams adopting PR contract checks.

---

## Failure & Recovery Plan
* **Quarantine Replay Workflow:** Once an upstream team either rolls back a faulty release or publishes `v2` of the contract (with explicit backward-compatible mapping such as `COALESCE(parcel_weight_kg, weight_kg)`), run an idempotent replay job reading `FROM quarantine_events WHERE topic = X AND replayed_at IS NULL`, re-validating against `v2`, upserting into Silver, and marking rows `replayed_at = NOW()`.
* **Alert Throttling:** Deduplicate quarantine alerts by `(topic, error_reason_signature)` per 15-minute window so a `500,000`-row bad deploy triggers one actionable PagerDuty/Slack alert rather than flooding on-call channels.
