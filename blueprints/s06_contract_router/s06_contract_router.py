import json
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, ClassVar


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


class ShipmentEventContractV1(SchemaContract):
    """Enforces strict types on required fields while permitting safe additive optional fields."""

    REQUIRED_TYPES: ClassVar[dict[str, type | tuple[type, ...]]] = {
        "event_id": str,
        "shipment_id": str,
        "postal_code": str,
        "weight_kg": (int, float),
    }

    KNOWN_OPTIONAL_TYPES: ClassVar[dict[str, type | tuple[type, ...]]] = {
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
        self._clock = clock or (lambda: datetime.now(UTC))

    def route_batch(self, raw_json_messages: list[str]) -> RoutingResult:
        result = RoutingResult()
        now = self._clock()
        for raw_msg in raw_json_messages:
            parsed: Any = None
            try:
                parsed = json.loads(raw_msg)
                if not isinstance(parsed, dict):
                    raise TypeError("JSON root must be an object")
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
