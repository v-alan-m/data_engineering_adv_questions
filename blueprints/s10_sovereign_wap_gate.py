### 🔍 Meta-Prompt for Higher-Reasoning Model Audit
> **System Instruction:** Act as a Principal Data Architect and Staff Data Engineering Interviewer at a top-tier tech company. Critically audit the data engineering architecture scenario, scale math, Python OOP reference blueprint, and Architecture Decision Record (ADR) below. Identify any subtle edge cases, flawed assumptions in storage/throughput calculations, anti-patterns in the Python OOP design, or missing failure modes. Provide an upgraded, production-hardened version of the ADR and code if any improvements can be made.

---

# Scenario 10 of 10 [Senior / Staff Level]: Multi-Region Active-Active Data Mesh, Data Residency & Zero-Downtime Backfill

## 1. The Prompt & Constraints
* **Role Target:** Senior / Staff Data Engineer (7–10+ Years)
* **Business Context:** A global mobility and EV-charging network operates across three sovereign regulatory regions: **EU-North (Stockholm/Copenhagen)**, **US-East (Virginia)**, and **AP-Southeast (Singapore)**. Under strict regional data sovereignty laws (EU GDPR + Singapore PDPA), raw driver telemetry and billing events must **never cross regional borders in unaggregated form**, while global executive leadership and fleet-planning teams require a unified, queryable **Global Fleet KPI Mesh** (`total_kwh_charged`, `station_uptime_pct`, `gross_revenue_eur`) updated within **15 minutes** of real-world events—plus the ability to run **zero-downtime historical backfills** whenever a domain team upgrades a Gold metric definition.
* **Scale & Volume:**
  * Regional event rates:
    * `EU-North`: `3,200 events/sec` (`~276.5M events/day`)
    * `US-East`: `4,500 events/sec` (`~388.8M events/day`)
    * `AP-Southeast`: `1,800 events/sec` (`~155.5M events/day`)
  * Global total: `9,500 events/sec` (`~820.8M events/day`; `~492 GB/day` raw JSON at `600 Bytes/event`).
  * Regional Lakehouse storage: `~95 TB` compressed Parquet per region (`~285 TB` globally).
* **Constraints:**
  * **Strict Data Sovereignty (Hard Boundary):** Zero raw PII or granular vehicle-level telemetry (`vehicle_vin`, `driver_id`, `gps_coords`) may replicate outside its home region's object storage. Only **k-anonymized (`k >= 50` vehicles), regional-grain aggregates** (`region`, `station_cluster_id`, `hour_bucket`, `currency_code`) may replicate to the Global Hub.
  * **Federated Domain Ownership (Data Mesh):** Each domain (`Charging Sessions`, `Grid Telemetry`, `Billing & Settlements`) owns its own Iceberg tables, SLAs, and versioned data products; centralized ETL bottlenecks are forbidden.
  * **Zero-Downtime Metric Upgrades:** Recomputing 2 years of historical Gold aggregates after changing a business formula must **never** expose partial/corrupted numbers or block live 15-minute dashboard queries.

---

## 2. Back-of-the-Envelope Scale Math
* **Regional Raw vs. Sovereign Aggregate Replication Volume:**
  * Raw global ingestion: `9,500 events/sec * 600 B = 5.7 MB/s` (`~492.5 GB/day` across all 3 regions).
  * Regional 15-minute rollups across `12,000` global charging station clusters (`~200 Bytes/row` aggregate):
    * `12,000 clusters * 96 intervals/day = 1,152,000 aggregate rows/day`.
    * `1,152,000 rows * 200 Bytes = 230.4 MB/day` uncompressed (`~45 MB/day` Parquet)—a **>10,000x cross-region bandwidth reduction** (`~520 Bytes/sec` replication traffic) while strictly enforcing `k >= 50` anonymization.
* **Cross-Region FX Normalization & Late-Event Consistency:**
  * Regional billing events arrive in local currencies (`DKK`, `SEK`, `EUR`, `USD`, `SGD`).
  * Every regional aggregate carries **both** `local_currency_amount` AND `eur_normalized_amount` stamped with the hourly ECB/central FX rate version (`fx_rate_version`), preventing non-deterministic currency drift during historical replays.
* **Zero-Downtime Blue/Green Iceberg Table Swap Math (2-Year Backfill):**
  * Recomputing 2 years (`730 days`) of hourly cluster aggregates (`730 * 24 * 12,000 = 210,240,000 rows` = `~8.4 GB` Parquet) inside a shadow table (`gold_fleet_kpis_v2`) takes `< 4 minutes` on a 16-vCPU Spark/DuckDB worker, followed by an **atomic metadata catalog pointer swap (`ALTER VIEW` / Iceberg WAP branch fast-forward)** taking `< 50 ms` with zero read downtime.

---

## 3. Model Answer: Architecture Decision Record (ADR-010)
* **Status:** Accepted
* **Decision:** Implement a **Sovereign Data Mesh + Write-Audit-Publish (WAP) Blue/Green Federation Architecture**:
  1. **Regional Sovereign Data Planes (`EU-North`, `US-East`, `AP-Southeast`):** Each region runs an autonomous, self-contained **Kafka + Flink/Spark + Apache Iceberg** stack inside local cloud boundaries. Raw Bronze/Silver tables never leave regional VPCs.
  2. **Sovereign K-Anonymized Outbox Gate:** Each domain publishes a **Federated Gold Data Product** (`gold_domain_hourly_rollup`) filtered through a deterministic **Sovereignty & Privacy Gate** that strips all PII/VIN identifiers, suppresses any station-cluster bucket with `distinct_vehicles < 50` (rolling low-volume stations into a regional `SUPPRESSED-POOL` bucket to prevent re-identification), and replicates *only* compliant aggregate Parquet partitions to the Global Query Mesh.
  3. **Write-Audit-Publish (WAP) & Shadow Blue/Green Backfills:** All domain pipelines write into an isolated **Iceberg WAP branch (`audit_branch`)**, execute automated data quality contracts (row-count continuity, non-negative kWh, FX rate completeness, `k >= 50` check), and fast-forward `main` atomically only upon passing. Multi-year formula upgrades materialize into a versioned shadow table (`_v2`) and cut over atomically via semantic view repointing.
* **Alternatives Considered & Rejected:**
  1. *Centralized Global Data Lake with Row-Level Access Control (RBAC):* Violates hard EU/APAC data residency laws; physically moving raw EU driver GPS/VIN records to a US-East bucket constitutes an unlawful cross-border transfer regardless of IAM permissions.
  2. *Live Cross-Region Federated SQL Queries (Trino querying EU + US + AP raw tables over WAN):* High cross-continent RTT (`120–220 ms` per round trip), fragile under regional network partitions, and risks leaking granular rows across borders in intermediate shuffle stages.
  3. *In-Place `UPDATE` / `TRUNCATE` During Historical Backfills:* Exposes half-computed metrics to executive dashboards during multi-hour backfills and destroys rollback safety if the new formula has a bug.
* **Trade-offs & Consequences:**
  * *Gain:* Full statutory compliance across EU/US/APAC, `< 15 minute` global visibility, resilience against single-region network outages (regional caches continue operating independently), and zero-downtime metric upgrades.
  * *Loss:* Higher infrastructure duplication (3 regional control/data planes instead of 1), small-station granularity is intentionally coarsened (`k >= 50` suppression) in global views, and cross-domain schema governance requires strict federated contract versioning.
* **Failure & Recovery Plan:**
  * **Regional Network Partition (Split-Brain):** If `AP-Southeast` loses WAN connectivity to the Global Hub for 6 hours, regional ingestion and WAP publishing continue uninterrupted locally; once WAN recovers, the asynchronous replication worker drains backlog partitions idempotently (`MERGE` on `(region, cluster_id, hour_bucket)`) and updates a `data_completeness_watermark` table so global dashboards display an explicit freshness banner rather than silent undercounts.
  * **Bad Backfill Rollback:** Retain the previous Blue table (`_v1`) or Iceberg snapshot for `14 days` post-cutover; rolling back a defective metric release is a `< 1 second` metadata pointer revert.

---

## 4. Python OOP Reference Implementation (See Paired Python Block Below)
from abc import ABC, abstractmethod
from dataclasses import dataclass
import hashlib

@dataclass(frozen=True)
class RegionalStationMetric:
    region: str
    station_cluster_id: str
    hour_bucket_utc: str
    distinct_vehicles: int
    total_kwh: float
    revenue_eur: float
    fx_rate_version: str

@dataclass(frozen=True)
class WapAuditReport:
    branch_name: str
    passed: bool
    published_rows: int
    suppressed_low_k_rows: int
    failure_reasons: tuple[str, ...]

class DataProductGate(ABC):
    @abstractmethod
    def sanitize_and_audit(
        self, branch_name: str, candidate_rows: list[RegionalStationMetric]
    ) -> tuple[list[RegionalStationMetric], WapAuditReport]:
        pass

class SovereignMeshWapGate(DataProductGate):
    """Enforces GDPR/PDPA k-anonymity suppression and WAP quality invariants."""

    MIN_K_ANONYMITY = 50
    ALLOWED_REGIONS = frozenset({"EU-NORTH", "US-EAST", "AP-SOUTHEAST"})

    def __init__(self, target_region: str, salt: str) -> None:
        if target_region not in self.ALLOWED_REGIONS:
            raise ValueError(f"Unsupported sovereign region: {target_region}")
        self._region = target_region
        self._salt = salt

    def _pseudonymize_cluster(self, raw_cluster_id: str) -> str:
        digest = hashlib.sha256(f"{self._salt}:{raw_cluster_id}".encode("utf-8")).hexdigest()
        return f"{self._region}-CL-{digest[:12]}"

    def sanitize_and_audit(
        self, branch_name: str, candidate_rows: list[RegionalStationMetric]
    ) -> tuple[list[RegionalStationMetric], WapAuditReport]:
        failures: list[str] = []
        compliant_rows: list[RegionalStationMetric] = []
        suppressed_count = 0
        if not candidate_rows:
            failures.append("Empty batch rejected by continuity audit.")
        for row in candidate_rows:
            if row.region != self._region:
                failures.append(f"Cross-region sovereignty leak detected: {row.region} in {self._region}")
                continue
            if row.total_kwh < 0 or row.revenue_eur < 0:
                failures.append(f"Negative metric invariant violated at {row.hour_bucket_utc}")
                continue
            if not row.fx_rate_version:
                failures.append(f"Missing FX rate version at {row.hour_bucket_utc}")
                continue
            if row.distinct_vehicles < self.MIN_K_ANONYMITY:
                suppressed_count += 1
                compliant_rows.append(
                    RegionalStationMetric(
                        region=row.region,
                        station_cluster_id=f"{self._region}-SUPPRESSED-POOL",
                        hour_bucket_utc=row.hour_bucket_utc,
                        distinct_vehicles=row.distinct_vehicles,
                        total_kwh=row.total_kwh,
                        revenue_eur=row.revenue_eur,
                        fx_rate_version=row.fx_rate_version,
                    )
                )
            else:
                compliant_rows.append(
                    RegionalStationMetric(
                        region=row.region,
                        station_cluster_id=self._pseudonymize_cluster(row.station_cluster_id),
                        hour_bucket_utc=row.hour_bucket_utc,
                        distinct_vehicles=row.distinct_vehicles,
                        total_kwh=row.total_kwh,
                        revenue_eur=row.revenue_eur,
                        fx_rate_version=row.fx_rate_version,
                    )
                )
        passed = len(failures) == 0
        report = WapAuditReport(
            branch_name=branch_name,
            passed=passed,
            published_rows=len(compliant_rows) if passed else 0,
            suppressed_low_k_rows=suppressed_count,
            failure_reasons=tuple(failures),
        )
        return (compliant_rows if passed else []), report
