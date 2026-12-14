### 🔍 Meta-Prompt for Higher-Reasoning Model Audit
> **System Instruction:** Act as a Principal Data Architect and Staff Data Engineering Interviewer at a top-tier tech company. Critically audit the data engineering architecture scenario, scale math, Python OOP reference blueprint, and Architecture Decision Record (ADR) below. Identify any subtle edge cases, flawed assumptions in storage/throughput calculations, anti-patterns in the Python OOP design, or missing failure modes. Provide an upgraded, production-hardened version of the ADR and code if any improvements can be made.

---

# Scenario 8 of 10 [Senior Level]: GDPR Crypto-Shredding, Row-Level Erasure & Lakehouse Compaction

## 1. The Prompt & Constraints
* **Role Target:** Senior Data Engineer (5–8+ Years)
* **Business Context:** A multi-brand European digital marketplace operating out of Copenhagen and serving 12 EU markets stores user clickstreams, order histories, and customer support transcripts in an open-source Lakehouse (**Apache Iceberg** on S3/MinIO). Under **GDPR Article 17 ("Right to be Forgotten")**, whenever a customer submits an erasure request, all Personally Identifiable Information (`name`, `email`, `ip_address`, `shipping_address`) must be **irrecoverably erased across both live tables and historical backups/snapshots within 72 hours**, without destroying aggregate financial metrics (e.g., total monthly revenue by country).
* **Scale & Volume:**
  * Total historical lakehouse footprint: `180 TB` compressed Parquet across `420,000` data files (`7 years` of retention for tax/accounting compliance).
  * Active user base: `25,000,000` users.
  * Daily GDPR erasure requests: `1,200` users/day (`~438,000` erasures/year).
  * Erasure SLA: Hard deadline of `72 hours` from user request timestamp; batch erasure jobs run once every `24 hours`.
* **Constraints:**
  * **Immutable Backup Paradox:** Standard S3/MinIO object versioning and Iceberg time-travel snapshots retain old Parquet files containing plaintext PII even after an `UPDATE` or `DELETE` statement is executed—violating GDPR unless vacuumed.
  * **Write-Amplification Budget:** Rewriting `180 TB` of historical files every night to scrub 1,200 users is financially and computationally impossible.
  * **Tax Compliance Retention:** Order amounts, timestamps, country codes, and product SKUs must remain intact for 7 years even after user PII is destroyed.

---

## 2. Back-of-the-Envelope Scale Math
* **Naive Full-Rewrite Cost (Why Physical Scrubbing Alone Fails):**
  * Even if 1,200 erased users touch just `2%` of historical partitions (`3.6 TB` of Parquet files/day):
    * `3.6 TB/day * 365 = 1.31 PB/year` of read/rewrite I/O solely for compliance.
* **Crypto-Shredding Key Vault Sizing (`25,000,000` Users):**
  * Each user is assigned a dedicated `256-bit` (`32-Byte`) AES-GCM Data Encryption Key (`DEK`) stored in a central **Key Management Vault** (`user_id` 16B + `encrypted_dek` 64B + `status` 8B + timestamps 16B `~ 128 Bytes/user`):
    * `25,000,000 users * 128 Bytes = 3,200,000,000 Bytes` (~`3.2 GB` total key-store size).
  * Deleting `1,200` keys/day requires **1,200 tiny point-deletes** (`~150 KB/day` I/O) instead of rewriting `3.6 TB` of Parquet files.
* **Per-Field Encryption Storage Overhead in Parquet:**
  * Encrypting 4 PII string columns (`~120 Bytes` plaintext per row) with AES-256-GCM (12-Byte IV + 16-Byte auth tag + Base64/binary overhead `~ +32 Bytes/field = +128 Bytes/row`) adds `< 8%` to total row size while leaving non-PII analytical columns (`country`, `order_total_eur`, `sku_id`, `created_at`) in **plaintext compressed Parquet** for full predicate pushdown and aggregation speed.
* **Hybrid Physical Purge Window (Cold vs. Hot Tier):**
  * Hot mutable operational tables (last 30 days, `~2.5 TB`): Run weekly Iceberg `DELETE` + `rewrite_data_files` + `expire_snapshots(older_than = 7 days)` to physically purge unencrypted staging logs.
  * Cold multi-year Lakehouse (`180 TB`): Rely on **Crypto-Shredding** (`DEK` destruction renders ciphertext mathematically unrecoverable across all Iceberg snapshots and S3 backups instantaneously).

---

## 3. Model Answer: Architecture Decision Record (ADR-008)
* **Status:** Accepted
* **Decision:** Implement a **Hybrid Crypto-Shredding + Iceberg Snapshot Expiration Architecture**:
  1. **Per-User Envelope Encryption (Crypto-Shredding):** At ingestion time, encrypt all PII columns (`email`, `full_name`, `ip_address`, `shipping_address`) using a per-user `AES-256-GCM` Data Encryption Key (`DEK`) fetched/cached from a dedicated **PII Key Vault** (backed by PostgreSQL/Vault + KMS Master Key `KEK`). Keep analytical dimensions (`country`, `order_amount`, `event_ts`) unencrypted so BI queries incur zero decryption overhead.
  2. **Instantaneous Erasure via Key Destruction:** Upon receiving a GDPR deletion event, permanently destroy the user's `DEK` in the Key Vault (`DELETE FROM user_encryption_keys WHERE user_id = ?`) and record an immutable audit tombstone (`erasure_audit_log` storing only salted `user_hash` + `erased_at`). Any subsequent read (or historical snapshot restore) attempts to decrypt PII, encounters `KeyDestroyedError`, and resolves PII columns to `"[GDPR_ERASED]"`.
  3. **Iceberg Metadata & Snapshot Hygiene:** Configure `history.expire.max-snapshot-age-ms = 604800000` (`7 days`) across all tables and run weekly orphan-file cleanup (`remove_orphan_files`) so any residual staging artifacts are purged well within regulatory windows.
* **Alternatives Considered & Rejected:**
  1. *Nightly `DELETE` / `UPDATE` Rewrite Across 180 TB Iceberg Tables:* Causes multi-terabyte daily write amplification, breaks time-travel auditing (since older snapshots still hold plaintext PII unless every snapshot is immediately expired), and risks missing the 72-hour SLA during cluster outages.
  2. *Store PII Only in a Separate OLTP Lookup Table (Normalized PII Vault):* Joining `50B+` historical clickstream/order rows against a `25M`-row PII table at query time creates massive distributed shuffle overhead whenever authorized analysts run PII-permitted workflows. Crypto-shredding keeps PII co-located in the Parquet row while keeping it cryptographically dead after key deletion.
  3. *Deterministic Hashing (`SHA-256(email)`) Without Encryption:* Cannot be reversed when authorized customer support or fraud teams legitimately need the user's email/address prior to a GDPR erasure request, and vulnerable to rainbow-table reversal on low-entropy fields like IPv4 addresses.
* **Trade-offs & Consequences:**
  * *Gain:* `O(1)` instant GDPR erasure across `180 TB` of data and all historical backups (`< 1 second` per user vs. hours of Spark rewrites), zero impact on non-PII financial aggregations, and full 7-year tax retention compliance.
  * *Loss:* High availability of the **Key Vault** becomes critical—if the Key Vault is unavailable or accidentally wiped, authorized PII reads fail globally; and Parquet compression ratios on encrypted PII columns drop to `1:1` (high-entropy ciphertext does not compress).
* **Failure & Recovery Plan:**
  * **Key Vault Disaster Recovery:** Replicate the Key Vault synchronously across Availability Zones with encrypted backups, *excluding* deleted keys (tombstone replay on backup restore ensures erased users stay permanently erased even after a point-in-time vault recovery).
  * **Erasure Queue Idempotency:** Process GDPR requests via an idempotent consumer (`DELETE ...` returns success whether 1 row or 0 rows were deleted) and verify zero active keys remain via a daily reconciliation check against the compliance request log.
