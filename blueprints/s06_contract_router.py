### 🔍 Meta-Prompt for Higher-Reasoning Model Audit
> **System Instruction:** Act as a Principal Data Architect and Staff Data Engineering Interviewer at a top-tier tech company. Critically audit the data engineering architecture scenario, scale math, Python OOP reference blueprint, and Architecture Decision Record (ADR) below. Identify any subtle edge cases, flawed assumptions in storage/throughput calculations, anti-patterns in the Python OOP design, or missing failure modes. Provide an upgraded, production-hardened version of the ADR and code if any improvements can be made.

---

# Scenario 6 of 10 [Mid Level]: Schema Evolution, Data Contracts & Breaking Upstream Changes

## 1. The Prompt & Constraints
* **Role Target:** Mid-Level Data Engineer (2–5 Years)
* **Business Context:** A rapidly growing logistics platform has 18 microservice teams publishing JSON shipment events (`order_created`, `parcel_scanned`, `delivered`) to a central event bus. Upstream software engineers deploy code 15+ times a day and frequently rename fields (`weight_kg` $\rightarrow$ `parcel_weight_kg`), change data types (`postal_code` from `INT` to `STRING` when expanding from Denmark to the UK/Netherlands), or drop fields without notifying the data team—breaking nightly dbt models and executive SLA dashboards every week.
* **Scale & Volume:**
  * `45,000,000` events/day across `12` distinct event topics (`~520 events/sec` average, `~2,200 events/sec` peak).
  * Average payload size: `800 Bytes`.
  * Downstream consumers: `35` core analytical tables in an open-source Lakehouse (**Apache Iceberg** + **dbt**).
* **Constraints:**
  * **Zero silent data corruption:** Bad or breaking records must never poison downstream Silver/Gold tables.
  * **Zero pipeline halting:** A breaking schema change in 1 of the 12 topics must **not** crash the ingestion pipeline for the other 11 topics or lose the incoming raw bytes.
  * **Zero-cost open-source enforcement:** Must rely on open-source tooling (JSON Schema / Avro + Python/Pydantic/DuckDB + Iceberg) integrated into CI/CD and runtime ingestion.

---

## 2. Back-of-the-Envelope Scale Math
* **Daily Raw Payload Volume:**
  \[\text{45,000,000 events/day} \times \text{800 Bytes} = 36,000,000,000\text{ Bytes/day} \approx \mathbf{36\text{ GB/day}}\text{ (raw JSON)}\]
* **Schema Registry / Validation CPU & Latency Budget:**
  * Peak ingestion rate: `2,200 events/sec`.
  * Validating a compiled JSON Schema / Pydantic v2 model (Rust-backed core) takes `~0.05 ms` per event on 1 vCPU (`~20,000 events/sec` single-core capacity).
  * CPU overhead across a 4-vCPU ingestion worker at peak burst (`2,200 events/sec`):
    \[\frac{2,200}{4 \times 20,000} \approx \mathbf{2.75\%\text{ CPU overhead}}\]
* **Quarantine / Dead-Letter Storage Sizing (Worst-Case Incident):**
  * If a faulty upstream deploy breaks 100% of one high-volume topic (`~10M events/day`) for 12 hours before rollback:
    \[\frac{10,000,000}{2} \times \text{800 Bytes} = \mathbf{4.0\text{ GB}}\text{ raw quarantined JSON}\]
  * Storing raw payloads as unparsed `STRING` columns in a partitioned quarantine Parquet table (`~5:1` ZSTD compression) consumes just **~800 MB**, allowing full replay once patched.

---

## 3. Model Answer: Architecture Decision Record (ADR-006)
* **Status:** Accepted
* **Decision:** Implement a **Two-Tier Shift-Left + Runtime Quarantine Data Contract Architecture**:
  1. **CI/CD Contract Gate (Shift-Left):** Store versioned **JSON Schemas / Avro schemas** in a central Git contract repository. Upstream microservice PRs run automated compatibility checks (`BACKWARD` compatibility enforced: only optional/nullable field additions allowed; renames, drops, and narrowing type casts fail CI).
  2. **Runtime Schema Router (Bronze $\rightarrow$ Silver Gate):** Keep the **Bronze layer schema-on-read** (storing raw JSON strings + metadata headers so no event is ever dropped at ingestion). During Bronze-to-Silver promotion, validate every record against the active contract:
     * **Additive changes** (new nullable columns) trigger automatic `ALTER TABLE ... ADD COLUMN` schema evolution in **Apache Iceberg**.
     * **Breaking changes** (type mismatches, missing required keys) are routed atomically to a **`quarantine_events` table** with exact error diagnostics and raw payload preservation, triggering a Slack/PagerDuty alert while valid records continue flowing uninterrupted.
* **Alternatives Considered & Rejected:**
  1. *Auto-Infer Schema on Every Batch (`mergeSchema = true` blindly):* Causes silent type widening (`INT` + `STRING` $\rightarrow$ `STRING` or `VARIANT`), breaking downstream SQL math (`SUM(postal_code)` or strict casts) and masking upstream bugs until finance reports fail.
  2. *Hard-Fail Ingestion Consumer on First Invalid Event:* Violates the zero-pipeline-halting constraint; a single malformed message blocks consumer offsets ("poison pill") and stalls all downstream dashboards.
  3. *Manual Coordination / Slack Announcements Before Deploys:* Fails reliably at scale with 18 autonomous engineering teams; human processes cannot enforce type safety across 15 daily deployments.
* **Trade-offs & Consequences:**
  * *Gain:* Complete immunity to "poison pill" pipeline crashes, zero data loss (raw bytes preserved for replay), and automated safe evolution for non-breaking additions.
  * *Loss:* Requires building a replay/reprocessing CLI tool to drain `quarantine_events` back into Silver after an upstream rollback or contract version bump, plus initial onboarding friction for microservice teams adopting contract PR checks.
* **Failure & Recovery Plan:**
  * **Quarantine Replay Workflow:** Once an upstream team either reverts a bad deploy or publishes `v2` of the data contract (with explicit mapping e.g. `COALESCE(parcel_weight_kg, weight_kg)`), run an idempotent replay job reading from `quarantine_events WHERE topic = X AND ingest_date BETWEEN ...`, re-validating against `v2`, inserting into Silver, and marking quarantined rows `replayed_at = NOW()`.

---

## 4. Python OOP Reference Implementation (Contract Validator & Quarantine Router)
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
from typing import Any, Callable


@dataclass(frozen=True)
class ContractViolation:
    event_id: str
    topic: str
    schema_version: str
    error_reason: str
    raw_payload: str
    quarantined_at: datetime


@dataclass
class RoutingResult:
    valid_records: list[dict[str, Any]] = field(default_factory=list)
    quarantined: list[ContractViolation] = field(default_factory=list)
    detected_new_optional_fields: set[str] = field(default_factory=set)


class SchemaContract(ABC):
    @property
    @abstractmethod
    def topic(self) -> str:
        pass

    @property
    @abstractmethod
    def version(self) -> str:
        pass

    @abstractmethod
    def validate_and_coerce(self, payload: dict[str, Any]) -> tuple[dict[str, Any], set[str]]:
        """Returns (coerced_record, new_optional_fields) or raises ValueError/TypeError."""
        pass


class ShipmentEventContractV1(SchemaContract):
    """Enforces strict types on required fields while permitting safe additive optional fields."""

    REQUIRED_TYPES: dict[str, type | tuple[type, ...]] = {
        "event_id": str,
        "shipment_id": str,
        "postal_code": str,
        "weight_kg": (int, float),
    }

    KNOWN_OPTIONAL_TYPES: dict[str, type | tuple[type, ...]] = {
        "hub_code": str,
        "is_fragile": bool,
    }

    @property
    def topic(self) -> str:
        return "shipment_events"

    @property
    def version(self) -> str:
        return "1.0.0"

    def validate_and_coerce(self, payload: dict[str, Any]) -> tuple[dict[str, Any], set[str]]:
        coerced: dict[str, Any] = {}
        new_fields: set[str] = set()
        for col, expected_type in self.REQUIRED_TYPES.items():
            if col not in payload or payload[col] is None:
                raise ValueError(f"Missing required field: '{col}'")
            val = payload[col]
            if isinstance(val, bool) or not isinstance(val, expected_type):
                raise TypeError(f"Field '{col}' expected {expected_type}, got {type(val)}")
            coerced[col] = float(val) if col == "weight_kg" else val
        known_keys = set(self.REQUIRED_TYPES) | set(self.KNOWN_OPTIONAL_TYPES)
        for col, val in payload.items():
            if col in self.REQUIRED_TYPES:
                continue
            if col in self.KNOWN_OPTIONAL_TYPES:
                if val is not None and not isinstance(val, self.KNOWN_OPTIONAL_TYPES[col]):
                    raise TypeError(f"Optional field '{col}' type mismatch: {type(val)}")
                coerced[col] = val
            elif col not in known_keys:
                new_fields.add(col)
                coerced[col] = val
        return coerced, new_fields


class ContractRouter:
    """Routes micro-batches into valid Silver records vs. Quarantine without halting."""

    def __init__(self, contract: SchemaContract, clock: Callable[[], datetime] | None = None) -> None:
        self._contract = contract
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def route_batch(self, raw_json_messages: list[str]) -> RoutingResult:
        result = RoutingResult()
        now = self._clock()
        for raw_msg in raw_json_messages:
            parsed: Any = None
            try:
                parsed = json.loads(raw_msg)
                if not isinstance(parsed, dict):
                    raise ValueError("JSON root must be an object")
                coerced, new_cols = self._contract.validate_and_coerce(parsed)
                result.valid_records.append(coerced)
                result.detected_new_optional_fields.update(new_cols)
            except (json.JSONDecodeError, ValueError, TypeError) as exc:
                event_id = "UNKNOWN"
                if isinstance(parsed, dict):
                    event_id = str(parsed.get("event_id", "UNKNOWN"))
                result.quarantined.append(
                    ContractViolation(
                        event_id=event_id,
                        topic=self._contract.topic,
                        schema_version=self._contract.version,
                        error_reason=f"{type(exc)}: {exc}",
                        raw_payload=raw_msg,
                        quarantined_at=now,
                    )
                )
        return result
