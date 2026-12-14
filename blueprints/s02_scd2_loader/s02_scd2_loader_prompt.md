### 🔍 Meta-Prompt for Higher-Reasoning Model Audit
> **System Instruction:** Act as a Principal Data Architect and Staff Data Engineering Interviewer at a top-tier tech company. Critically audit the data engineering architecture scenario, scale math, Python OOP reference blueprint, and Architecture Decision Record (ADR) below. Identify any subtle edge cases, flawed assumptions in storage/throughput calculations, anti-patterns in the Python OOP design, or missing failure modes. Provide an upgraded, production-hardened version of the ADR and code if any improvements can be made.

---

# Scenario 2 of 10 [Entry Level]: Daily OLTP-to-Warehouse Ingestion & SCD Type 2 Dimension Modeling

## 1. The Prompt & Constraints
* **Role Target:** Entry-Level Data Engineer (0–2 Years)
* **Business Context:** A subscription SaaS company runs its production application on PostgreSQL. The BI team needs a nightly analytical pipeline to track customer subscription tiers (`Free`, `Pro`, `Enterprise`) over time so finance can accurately attribute historical revenue when customers upgrade or downgrade.
* **Scale & Volume:**
  * Total customer table size: `2,000,000` active/historical users.
  * Average row size: `250 Bytes`.
  * Daily mutation rate: `2%` of users either sign up or change their subscription tier (`40,000` changed/new records per day).
  * Retention requirement: `5 years` of full historical state changes.
* **Constraints:**
  * Production PostgreSQL read-replica allows analytical extraction queries only during a **30-minute maintenance window** (`02:00–02:30 UTC`).
  * No Change Data Capture (CDC) log-mining tools (like Debezium/Kafka) are permitted yet; extraction must use SQL watermark polling (`updated_at`).
  * Target warehouse: Local/cloud **DuckDB** analytical database.

---

## 2. Back-of-the-Envelope Scale Math
* **Initial Full Snapshot Size (Day 0):**
  \[\text{2,000,000 rows} \times \text{250 Bytes} = 500,000,000\text{ Bytes} \approx \mathbf{500\text{ MB}}\]
* **Daily Incremental Extract Volume (2% Churn/Updates):**
  \[\text{40,000 rows/day} \times \text{250 Bytes} = 10,000,000\text{ Bytes/day} \approx \mathbf{10\text{ MB/day}}\]
* **5-Year Cumulative SCD Type 2 Table Growth:**
  * Every update expires 1 old row and inserts 1 new row (net +1 row per mutation/insert):
  \[\text{2,000,000 initial} + (\text{40,000 rows/day} \times 365 \times 5) = 2,000,000 + 73,000,000 = \mathbf{75,000,000\text{ total rows}}\]
  \[\text{75,000,000 rows} \times \text{250 Bytes} \approx \mathbf{18.75\text{ GB}}\text{ uncompressed (}\approx \mathbf{4–6\text{ GB}}\text{ compressed in DuckDB)}\]
* **Extraction Window Throughput Requirement:**
  * Extracting `10 MB` (or even a full `500 MB` fallback) over a standard `100 Mbps` (`12.5 MB/s`) internal network link takes **< 1 second** (incremental) to **~40 seconds** (full), comfortably fitting inside the 30-minute SLA.

---

## 3. Model Answer: Architecture Decision Record (ADR-002)
* **Status:** Accepted
* **Decision:** Implement an **incremental watermark extraction** (`WHERE updated_at >= last_successful_watermark - INTERVAL '15 minutes'`) paired with a **Slowly Changing Dimension Type 2 (SCD Type 2)** merge pattern in DuckDB using surrogate keys (`user_sk`), row hashes (`row_hash`), `valid_from`, `valid_to`, and `is_current` flags.
* **Alternatives Considered & Rejected:**
  1. *Truncate & Reload Daily (SCD Type 1):* Destroys historical subscription states; finance cannot calculate historical MRR accurately after a user downgrades.
  2. *Daily Full Table Snapshots (`snapshot_date` partitioning):* Storing 2M rows every day for 5 years creates \(2,000,000 \times 1,825 = \mathbf{3.65\text{ billion rows}}\) (~912 GB uncompressed) vs. **75M rows** (~18.75 GB) with SCD Type 2—a **~48x storage bloat** for mostly unchanged rows.
  3. *Strict `>` Watermark Without Overlap Window:* Vulnerable to missing in-flight transactions whose `updated_at` timestamp was assigned before commit time. A 15-minute lookback overlap + hash deduplication prevents silent data loss.
* **Trade-offs & Consequences:**
  * *Gain:* Compact historical storage, exact point-in-time (`AS OF`) joins, and minimal load on the OLTP replica.
  * *Loss:* Intra-day state changes (e.g., upgrading and downgrading within the same day) are collapsed into the end-of-day state; hard `DELETE`s in Postgres are invisible to `updated_at` polling (must use soft-deletes `deleted_at`).
* **Failure & Recovery Plan:**
  * Wrap the SCD Type 2 close-and-insert step inside a single **ACID database transaction** in DuckDB.
  * Store the high-watermark in a metadata audit table *only* after the transaction commits; on failure, re-running automatically re-pulls from the last committed watermark idempotently.
