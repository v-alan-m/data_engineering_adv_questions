# ADR-008: Adopt Per-User Envelope Crypto-Shredding & Snapshot Expiration for GDPR Lakehouse Erasure

* **Status:** Accepted
* **Date:** 2026-12-14
* **Target Role Level:** Senior Data Engineer (5–8+ Years)
* **File Path:** `/adrs/008-gdpr-crypto-shredding-lakehouse-erasure.md`

---

## Context & Scale Math
* **Business Context:** A multi-brand European digital marketplace headquartered in Copenhagen and serving 12 EU markets stores user clickstreams, order histories, and support transcripts in an open-source Lakehouse (**Apache Iceberg** on S3/MinIO). Under **GDPR Article 17 ("Right to be Forgotten")**, all Personally Identifiable Information (`name`, `email`, `ip_address`, `shipping_address`) must be irrecoverably erased across both live tables and historical snapshots/backups within `72 hours`, while preserving non-PII financial metrics (revenue by country, SKU, timestamp) for 7-year statutory tax retention.
* **Team Size & Operational Capacity:** 7 senior/mid data platform and security engineers supporting `40+` analysts across 12 European markets and an internal Data Protection Officer (DPO) compliance audit team.
* **Read / Write SLAs:**
  * *Erasure SLA:* Hard statutory ceiling of **`<= 72 hours`** from customer erasure request to irrecoverable PII destruction across all active tables and backups (batch erasure consumer runs every `24 hours`).
  * *Read SLA:* Non-PII analytical queries (`SUM(order_total_eur) GROUP BY country, month`) incur **`0 ms` decryption overhead**; authorized PII support/fraud lookups complete in `< 2 seconds`.
* **Budget & Compliance Constraints:**
  * Rewriting multi-terabyte historical Parquet partitions nightly is financially and computationally prohibited.
  * Immutable S3/MinIO object versioning and Iceberg time-travel snapshots must not retain recoverable plaintext PII after erasure.
* **Data Volume, Rewrite Avoidance & Key Vault Math:**
  * *Lakehouse Footprint:* **`180 TB`** compressed Parquet across `420,000` data files (`7 years` retention); `25,000,000` active users; **`1,200` GDPR erasure requests/day** (`~438,000/year`).
  * *Naive Physical Rewrite Cost:* Even if `1,200` erased users touch just `2%` of historical partitions (`3.6 TB/day`), rewriting Parquet files consumes `3.6 TB/day * 365` = **`1.31 PB/year`** of read/rewrite I/O solely for compliance.
  * *Crypto-Shredding Key Vault Footprint:* Storing one `256-bit` (`32-Byte`) AES-GCM Data Encryption Key (`DEK`) per user (`user_id` 16B + KMS-wrapped `encrypted_dek` 64B + status/timestamps 48B `~ 128 Bytes/user`) across `25,000,000` users requires `25M * 128 B` = **`3.2 GB`** total key-store size. Purging `1,200` keys/day requires **`~150 KB/day`** of point deletes instead of `3.6 TB/day` of Parquet rewrites.
  * *Row-Level Encryption Overhead:* Encrypting 4 PII string columns (`~120 Bytes` plaintext) with AES-256-GCM (12B IV + 16B auth tag + encoding `~ +32 Bytes/column`) adds `< 8%` to row size while leaving all analytical columns in plaintext compressed Parquet.

---

## Decision
Implement a **Hybrid Crypto-Shredding + Iceberg Snapshot Expiration Architecture**:
1. **Per-User Envelope Encryption at Ingestion:** Encrypt all PII columns (`email`, `full_name`, `ip_address`, `shipping_address`) using a per-user `AES-256-GCM` Data Encryption Key (`DEK`) managed by a dedicated **PII Key Vault** (PostgreSQL + KMS Master Key `KEK`). Keep analytical dimensions (`country_code`, `order_total_eur`, `sku_id`, `event_ts`) unencrypted for native Parquet predicate pushdown.
2. **Instantaneous `O(1)` Erasure via Key Destruction:** Upon receiving a GDPR erasure event, permanently delete the user's `DEK` from the Key Vault (`DELETE FROM user_encryption_keys WHERE user_id = ?`) and log an anonymized tombstone (`salted_user_hash`, `erased_at`) in `erasure_audit_log`. Any future query or historical backup restore attempting to decrypt PII encounters `KeyDestroyedError` and resolves PII columns to `"[GDPR_ERASED]"`.
3. **Iceberg Snapshot & Orphan Hygiene:** Set `history.expire.max-snapshot-age-ms = 604800000` (`7 days`) across all tables and schedule weekly `remove_orphan_files` maintenance so residual staging artifacts expire cleanly.

---

## Alternatives Considered & Rejected
1. **Nightly `DELETE` / `UPDATE` File Rewrites Across 180 TB Iceberg Tables:**
   * *Why Rejected:* Generates `~1.31 PB/year` of write amplification, leaves plaintext PII inside older Iceberg snapshots and S3 object versions until vacuumed, and risks breaching the `72-hour` statutory deadline during cluster outages.
2. **Normalized Separate PII Lookup Table (`dim_user_pii`):**
   * *Why Rejected:* Joining `50B+` historical clickstream/order rows against a `25M`-row PII table at query time creates massive distributed shuffle overhead whenever authorized fraud or customer-support analysts query user records.
3. **One-Way Deterministic Hashing (`SHA-256(email)`):**
   * *Why Rejected:* Irreversibly breaks legitimate pre-erasure customer support and fraud workflows that require plaintext shipping addresses/emails, and leaves low-entropy fields (such as IPv4 addresses) vulnerable to rainbow-table reversal.

---

## Consequences & Trade-offs
* **What Gets Better:**
  * Reduces GDPR erasure execution time from hours of multi-terabyte Spark rewrites to **`< 1 second` (`O(1)` key deletion)** across all `180 TB` of live tables, Iceberg snapshots, and cold S3 backups simultaneously.
  * Preserves 100% of 7-year financial tax aggregations with zero query performance penalty.
* **What Gets Harder:**
  * Makes the **PII Key Vault** a Tier-0 availability dependency—authorized PII reads fail globally if the Key Vault is unreachable, and accidental key loss cannot be undone.
  * Encrypted PII columns have high entropy (`1:1` compression ratio), slightly increasing Parquet storage size (`~6–8%`).

---

## Failure & Recovery Plan
* **Key Vault High Availability & Tombstone-Safe Backups:** Deploy the PII Key Vault with synchronous multi-AZ replication and encrypted backups. Crucially, backup restores *must replay `erasure_audit_log` tombstones before reopening traffic* so a point-in-time vault recovery never resurrects a GDPR-erased user's `DEK`.
* **Idempotent Erasure Consumer & Daily DPO Reconciliation:** Make key deletion idempotent (`DELETE` succeeds whether 1 or 0 rows are affected) and run a daily reconciliation job verifying `0` active `DEK`s exist for any user ID logged in the compliance request queue.
