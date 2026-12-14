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

---

## 4. Python OOP Reference Implementation (See Paired Python Block Below)
from abc import ABC, abstractmethod
from dataclasses import dataclass
import base64
import os
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


class KeyDestroyedError(Exception):
    """Raised when attempting to decrypt PII for a GDPR-erased user."""


class KeyVault(ABC):
    @abstractmethod
    def get_or_create_dek(self, user_id: str) -> bytes:
        pass

    @abstractmethod
    def get_dek(self, user_id: str) -> bytes:
        pass

    @abstractmethod
    def crypto_shred(self, user_id: str) -> bool:
        pass


class InMemoryPiiKeyVault(KeyVault):
    """Simulates a dedicated per-user Data Encryption Key (DEK) store."""

    def __init__(self) -> None:
        self._keys: dict[str, bytes] = {}
        self._shredded_users: set[str] = set()

    def get_or_create_dek(self, user_id: str) -> bytes:
        if user_id in self._shredded_users:
            raise KeyDestroyedError(f"User {user_id} has been crypto-shredded under GDPR.")
        if user_id not in self._keys:
            self._keys[user_id] = AESGCM.generate_key(bit_length=256)
        return self._keys[user_id]

    def get_dek(self, user_id: str) -> bytes:
        if user_id in self._shredded_users or user_id not in self._keys:
            raise KeyDestroyedError(f"DEK unavailable or destroyed for user {user_id}.")
        return self._keys[user_id]

    def crypto_shred(self, user_id: str) -> bool:
        existed = user_id in self._keys
        self._keys.pop(user_id, None)
        self._shredded_users.add(user_id)
        return existed


@dataclass(frozen=True)
class CryptoShredderConfig:
    pii_fields: tuple[str, ...] = ("email", "full_name", "ip_address")
    erased_placeholder: str = "[GDPR_ERASED]"


class PiiCryptoTransformer:
    """Encrypts PII columns at ingestion and safely resolves erased records at read time."""

    def __init__(self, vault: KeyVault, config: CryptoShredderConfig) -> None:
        self._vault = vault
        self._config = config

    def protect_record(self, user_id: str, record: dict) -> dict:
        dek = self._vault.get_or_create_dek(user_id)
        aesgcm = AESGCM(dek)
        protected = dict(record)
        for field_name in self._config.pii_fields:
            raw_val = protected.get(field_name)
            if raw_val is not None:
                nonce = os.urandom(12)
                ciphertext = aesgcm.encrypt(nonce, str(raw_val).encode("utf-8"), None)
                protected[field_name] = base64.b64encode(nonce + ciphertext).decode("ascii")
        return protected

    def reveal_record(self, user_id: str, protected_record: dict) -> dict:
        revealed = dict(protected_record)
        try:
            dek = self._vault.get_dek(user_id)
            aesgcm = AESGCM(dek)
        except KeyDestroyedError:
            for field_name in self._config.pii_fields:
                if field_name in revealed:
                    revealed[field_name] = self._config.erased_placeholder
            return revealed
        for field_name in self._config.pii_fields:
            encoded = revealed.get(field_name)
            if encoded is not None:
                blob = base64.b64decode(encoded.encode("ascii"))
                nonce, ciphertext = blob[:12], blob[12:]
                plaintext = aesgcm.decrypt(nonce, ciphertext, None).decode("utf-8")
                revealed[field_name] = plaintext
        return revealed
