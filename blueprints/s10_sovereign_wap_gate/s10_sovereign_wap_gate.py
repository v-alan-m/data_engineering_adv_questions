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
