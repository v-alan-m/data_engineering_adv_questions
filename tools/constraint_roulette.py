import argparse
import glob
import random
import re
import sys
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum
from pathlib import Path
from typing import Literal


class DifficultyTier(str, Enum):
    ENTRY = "entry"
    MID = "mid"
    SENIOR = "senior"


@dataclass(frozen=True)
class BaseScenario:
    scenario_id: str
    title: str
    tier: DifficultyTier
    domain: str
    business_problem: str
    daily_events: int
    avg_payload_bytes: int
    retention_days: int
    target_stack_hint: str
    team_size: str = "4 data platform engineers"
    read_write_sla: str = "Write: <= 15m batch | Read: p95 < 2s analytical queries"

    @property
    def daily_raw_gb(self) -> float:
        return round((self.daily_events * self.avg_payload_bytes) / 1_000_000_000, 2)

    @property
    def avg_events_per_sec(self) -> float:
        return round(self.daily_events / 86_400, 1)

    @property
    def total_raw_tb(self) -> float:
        return round((self.daily_raw_gb * self.retention_days) / 1_000, 2)


@dataclass(frozen=True)
class RouletteConstraint:
    code: str
    category: str
    description: str
    incompatible_codes: tuple[str, ...] = ()


@dataclass(frozen=True)
class DrillSession:
    session_id: str
    adr_number: int
    generated_at_utc: str
    scenario: BaseScenario
    constraints: tuple[RouletteConstraint, ...]
    duration_minutes: int


@dataclass(frozen=True)
class GradeReport:
    file_path: Path
    passed: bool
    score_pct: int
    checks_passed: tuple[str, ...]
    issues_found: tuple[str, ...]


class ScenarioRepository(ABC):
    @abstractmethod
    def get_scenarios(self, tier: DifficultyTier | None = None) -> list[BaseScenario]:
        pass

    @abstractmethod
    def get_constraints(self) -> list[RouletteConstraint]:
        pass


class InMemoryDataEngRepository(ScenarioRepository):
    """Curated bank of realistic Data Engineering scenarios and adversarial constraints."""

    _SCENARIOS: tuple[BaseScenario, ...] = (
        BaseScenario(
            scenario_id="SC-01",
            title="Web Clickstream Ingestion & Warehouse Storage",
            tier=DifficultyTier.ENTRY,
            domain="E-Commerce",
            business_problem=(
                "Ingest hourly web clickstream logs into an analytical store "
                "for marketing funnel queries."
            ),
            daily_events=25_000_000,
            avg_payload_bytes=500,
            retention_days=365,
            target_stack_hint="Object Storage + Parquet + DuckDB",
            team_size="2 generalist engineers",
            read_write_sla="Write: 60m batch | Read: p95 < 3s",
        ),
        BaseScenario(
            scenario_id="SC-02",
            title="Subscription Tier History & Historical MRR Tracking",
            tier=DifficultyTier.ENTRY,
            domain="B2B SaaS",
            business_problem=(
                "Track customer plan upgrades/downgrades from PostgreSQL "
                "so finance can audit historical MRR."
            ),
            daily_events=50_000,
            avg_payload_bytes=300,
            retention_days=1825,
            target_stack_hint="Postgres + Incremental Watermark + SCD Type 2",
            team_size="2 analytics engineers",
            read_write_sla="Write: 30m nightly window | Read: < 2s",
        ),
        BaseScenario(
            scenario_id="SC-03",
            title="Offline-First Mobile Workout Telemetry Pipeline",
            tier=DifficultyTier.MID,
            domain="Consumer Fitness",
            business_problem=(
                "Deduplicate mobile workout events arriving out-of-order "
                "after prolonged offline gym/subway sessions."
            ),
            daily_events=120_000_000,
            avg_payload_bytes=400,
            retention_days=730,
            target_stack_hint="Apache Iceberg + Bounded Watermark MERGE",
            team_size="4 data engineers",
            read_write_sla="Write: < 5m hourly | Read: < 4s",
        ),
        BaseScenario(
            scenario_id="SC-04",
            title="Real-Time Loan Origination CDC & Hard Deletes",
            tier=DifficultyTier.MID,
            domain="Fintech Lending",
            business_problem=(
                "Replicate PostgreSQL loan mutations and physical DELETEs "
                "into a Lakehouse within 5 minutes."
            ),
            daily_events=30_000_000,
            avg_payload_bytes=750,
            retention_days=2555,
            target_stack_hint="Debezium + Kafka + Iceberg Merge-on-Read",
            team_size="5 data platform engineers",
            read_write_sla="Write: <= 5m p99 | Read: < 3s",
        ),
        BaseScenario(
            scenario_id="SC-05",
            title="High-Skew Ad Impression & Click Attribution Join",
            tier=DifficultyTier.MID,
            domain="Ad-Tech",
            business_problem=(
                "Join 1.5B daily impressions against clicks where 65% of "
                "traffic belongs to 5 bot/retailer keys."
            ),
            daily_events=1_500_000_000,
            avg_payload_bytes=300,
            retention_days=365,
            target_stack_hint="PySpark + Pre-Aggregation + Isolated Key Salting",
            team_size="4 data engineers",
            read_write_sla="Write: < 20m nightly | Read: < 2s",
        ),
        BaseScenario(
            scenario_id="SC-06",
            title="Multi-Service Shipment Schema Contract Gate",
            tier=DifficultyTier.MID,
            domain="Global Logistics",
            business_problem=(
                "Protect 35 downstream dbt models from 18 microservice teams "
                "deploying breaking JSON changes daily."
            ),
            daily_events=45_000_000,
            avg_payload_bytes=800,
            retention_days=1095,
            target_stack_hint="JSON Schema CI Gate + Runtime Quarantine Router",
            team_size="6 data engineers",
            read_write_sla="Write: Zero poison-pill halts | Read: <= 15m",
        ),
        BaseScenario(
            scenario_id="SC-07",
            title="Sub-50ms Payment Fraud Feature Store",
            tier=DifficultyTier.SENIOR,
            domain="European Payments",
            business_problem=(
                "Serve rolling 10m/1h/24h card features at <15ms p99 while "
                "guaranteeing zero training-serving skew."
            ),
            daily_events=350_000_000,
            avg_payload_bytes=600,
            retention_days=730,
            target_stack_hint="Kafka + Flink Pane State + Valkey + Iceberg",
            team_size="6 senior ML/data engineers",
            read_write_sla="Write: < 2s lag | Read: p99 < 15ms",
        ),
        BaseScenario(
            scenario_id="SC-08",
            title="GDPR Right-to-be-Forgotten Across Multi-Year Lakehouse",
            tier=DifficultyTier.SENIOR,
            domain="EU Digital Marketplace",
            business_problem=(
                "Irrecoverably erase PII for 1,200 users/day across 180 TB of "
                "snapshots within 72h while keeping tax revenue."
            ),
            daily_events=200_000_000,
            avg_payload_bytes=650,
            retention_days=2555,
            target_stack_hint="Per-User AES-GCM Crypto-Shredding + Iceberg",
            team_size="7 platform & security engineers",
            read_write_sla="Erasure: <= 72h | Read: 0ms non-PII overhead",
        ),
        BaseScenario(
            scenario_id="SC-09",
            title="Multi-Tenant Warehouse FinOps & Noisy-Neighbor Isolation",
            tier=DifficultyTier.SENIOR,
            domain="Enterprise SaaS",
            business_problem=(
                "Cut compute scan spend by 65% and isolate 3 mega-tenants "
                "generating 58% of all rows."
            ),
            daily_events=110_000_000,
            avg_payload_bytes=450,
            retention_days=1095,
            target_stack_hint="Iceberg Hidden Bucket Partitioning + Query Governor",
            team_size="6 platform engineers",
            read_write_sla="Write: Hourly batch | Read: p95 < 1.5s SMB",
        ),
        BaseScenario(
            scenario_id="SC-10",
            title="Sovereign Multi-Region Active-Active EV Data Mesh",
            tier=DifficultyTier.SENIOR,
            domain="Global EV Mobility",
            business_problem=(
                "Federate EU, US, and APAC charging metrics within 15m "
                "without moving raw driver PII across borders."
            ),
            daily_events=820_000_000,
            avg_payload_bytes=600,
            retention_days=1825,
            target_stack_hint="Sovereign Regional Planes + K-Anonymized WAP Mesh",
            team_size="12 domain + 3 governance engineers",
            read_write_sla="Write: <= 15m rollup | Read: p95 < 2s",
        ),
    )

    _CONSTRAINTS: tuple[RouletteConstraint, ...] = (
        RouletteConstraint(
            code="C-LATENCY-5M",
            category="SLA & Latency",
            description="End-to-end data freshness SLA tightened to <= 5 minutes at p99.",
            incompatible_codes=("C-BATCH-ONLY",),
        ),
        RouletteConstraint(
            code="C-BATCH-ONLY",
            category="Cost & Simplicity",
            description=(
                "Zero streaming clusters allowed (no Flink/Kafka); "
                "must run on scheduled batch compute."
            ),
            incompatible_codes=("C-LATENCY-5M",),
        ),
        RouletteConstraint(
            code="C-GDPR-24H",
            category="Compliance & Privacy",
            description=(
                "GDPR Article 17 erasure must purge single-user PII across "
                "live tables & backups within 24 hours."
            ),
        ),
        RouletteConstraint(
            code="C-SKEW-10X",
            category="Traffic & Scale",
            description=(
                "Extreme key skew: top 0.1% of keys generate 70% of traffic "
                "during 10x flash bursts."
            ),
        ),
        RouletteConstraint(
            code="C-LATE-72H",
            category="Data Reliability",
            description=(
                "Up to 5% of mobile/edge events arrive 48–72 hours late "
                "with duplicate retry IDs."
            ),
        ),
        RouletteConstraint(
            code="C-BUDGET-CUT",
            category="FinOps",
            description=(
                "Cloud compute & storage budget slashed by 50%; "
                "zero managed SaaS warehouses permitted."
            ),
        ),
        RouletteConstraint(
            code="C-SCHEMA-CHAOS",
            category="Governance",
            description=(
                "Upstream producers deploy breaking field renames and "
                "type changes without prior notice."
            ),
        ),
        RouletteConstraint(
            code="C-WORKER-RAM-4G",
            category="Infrastructure",
            description=(
                "Transformation workers are strictly capped at 4 GB RAM "
                "per container (OOMKill risk)."
            ),
        ),
        RouletteConstraint(
            code="C-ZERO-DOWNTIME-BF",
            category="Operations",
            description=(
                "Must support 2-year historical formula backfills with "
                "zero dashboard downtime or partial reads."
            ),
        ),
        RouletteConstraint(
            code="C-SOVEREIGN-EU",
            category="Data Residency",
            description=(
                "Raw PII rows cannot leave EU-North object storage; "
                "only k-anonymized (k>=50) rollups may federate."
            ),
        ),
    )

    def get_scenarios(self, tier: DifficultyTier | None = None) -> list[BaseScenario]:
        if tier is None:
            return list(self._SCENARIOS)
        return [s for s in self._SCENARIOS if s.tier == tier]

    def get_constraints(self) -> list[RouletteConstraint]:
        return list(self._CONSTRAINTS)


class DrillGenerator:
    """Generates reproducible or random Constraint Roulette sessions without contradictory rules."""

    def __init__(self, repo: ScenarioRepository, seed: int | None = None) -> None:
        self._repo = repo
        self._rng = random.Random(seed)

    def spin(
        self,
        tier: DifficultyTier | None = None,
        num_constraints: int = 2,
        duration_minutes: int = 15,
        adr_number: int = 1,
    ) -> DrillSession:
        scenarios = self._repo.get_scenarios(tier)
        if not scenarios:
            raise ValueError(f"No scenarios available for tier: {tier}")

        chosen_scenario = self._rng.choice(scenarios)
        pool = self._repo.get_constraints()
        self._rng.shuffle(pool)

        selected: list[RouletteConstraint] = []
        blocked_codes: set[str] = set()
        for candidate in pool:
            if len(selected) >= num_constraints:
                break
            if candidate.code in blocked_codes:
                continue
            selected.append(candidate)
            blocked_codes.add(candidate.code)
            blocked_codes.update(candidate.incompatible_codes)

        now_utc = datetime.now(UTC)
        session_id = (
            f"DRILL-{now_utc.strftime('%Y%m%d-%H%M%S')}-{chosen_scenario.scenario_id}"
        )
        return DrillSession(
            session_id=session_id,
            adr_number=adr_number,
            generated_at_utc=now_utc.strftime("%Y-%m-%d %H:%M:%S UTC"),
            scenario=chosen_scenario,
            constraints=tuple(selected),
            duration_minutes=duration_minutes,
        )


class AdrScaffoldWriter:
    """Auto-detects the next sequential ADR index in ./adrs/ and scaffolds a standard ADR file."""

    _SEQ_PATTERN = re.compile(r"^(\d{3})-.*\.md$")

    def __init__(
        self,
        output_dir: Path,
        naming_mode: Literal["sequential", "drill"] = "sequential",
    ) -> None:
        self._output_dir = output_dir
        self._naming_mode = naming_mode

    @staticmethod
    def _slugify(text: str) -> str:
        return re.sub(r"[^a-zA-Z0-9]+", "-", text.lower()).strip("-")[:55]

    def detect_next_adr_number(self) -> int:
        if not self._output_dir.exists():
            return 1

        highest = 0
        for entry in self._output_dir.iterdir():
            if entry.is_file():
                match = self._SEQ_PATTERN.match(entry.name)
                if match:
                    highest = max(highest, int(match.group(1)))
        return highest + 1

    def write_template(self, session: DrillSession) -> Path:
        self._output_dir.mkdir(parents=True, exist_ok=True)
        slug = self._slugify(session.scenario.title)
        seq_prefix = f"{session.adr_number:03d}"

        if self._naming_mode == "sequential":
            file_name = f"{seq_prefix}-{slug}.md"
        else:
            file_name = f"{session.session_id.lower()}-{slug}.md"

        file_path = self._output_dir / file_name
        date_only = session.generated_at_utc.split(" ")[0]
        scenario = session.scenario

        lines: list[str] = [
            f"# ADR-{seq_prefix}: {scenario.title}",
            "",
            "* **Status:** Proposed",
            f"* **Date:** {date_only}",
            f"* **Target Role Level:** {scenario.tier.value.upper()}",
            f"* **File Path:** `/adrs/{file_name}`",
            (
                f"* **Drill Session:** `{session.session_id}` "
                f"({session.duration_minutes}m timebox)"
            ),
            "",
            "---",
            "",
            "## Context & Scale Math",
            f"* **Business Context:** {scenario.business_problem}",
            f"* **Team Size & Operational Capacity:** {scenario.team_size}",
            f"* **Read / Write SLAs:** {scenario.read_write_sla}",
            f"* **Reference Stack Hint:** {scenario.target_stack_hint}",
            "* **Active Roulette Constraints:**",
        ]

        for constraint in session.constraints:
            lines.append(
                f"  * **[{constraint.code} - {constraint.category}]:** "
                f"{constraint.description}"
            )

        lines.extend([
            "* **Data Volume & Back-of-the-Envelope Math:**",
            (
                f"  * *Baseline Ingestion:* `{scenario.daily_events:,}` events/day "
                f"(`~{scenario.avg_events_per_sec}` events/sec) at "
                f"`{scenario.avg_payload_bytes} B` = "
                f"**`{scenario.daily_raw_gb} GB/day`** raw."
            ),
            (
                f"  * *Retention Footprint ({scenario.retention_days} days):* "
                f"**`{scenario.total_raw_tb} TB`** raw."
            ),
            (
                "  * *Compressed Storage & State/Shuffle Estimate:* TODO "
                "(calculate Parquet compression, checkpoint state, or partition sizes)"
            ),
            "",
            "---",
            "",
            "## Decision",
            (
                "TODO: State your chosen storage format, ingestion pattern, "
                "partitioning/indexing key, and compute engine addressing all "
                "active constraints."
            ),
            "",
            "---",
            "",
            "## Alternatives Considered & Rejected",
            "1. **Alternative A:**",
            (
                "   * *Why Rejected:* TODO "
                "(tie directly to scale math or an active constraint)."
            ),
            "2. **Alternative B:**",
            (
                "   * *Why Rejected:* TODO "
                "(tie directly to scale math or an active constraint)."
            ),
            "",
            "---",
            "",
            "## Consequences & Trade-offs",
            "* **What Gets Better:**",
            "  * TODO",
            "* **What Gets Harder:**",
            "  * TODO",
            "",
            "---",
            "",
            "## Failure & Recovery Plan",
            (
                "* **Primary Failure Mode & Mitigation:** TODO "
                "(e.g., OOM, upstream poison pill, WAL lag, or WAN partition)."
            ),
            "* **Idempotent Backfill / Replay Strategy:** TODO",
            "",
        ])

        file_path.write_text("\n".join(lines), encoding="utf-8")
        return file_path


class AdrCompletenessGrader:
    """Structural linter that validates ADR files before LLM review or Git commit."""

    REQUIRED_SECTIONS: tuple[str, ...] = (
        "## Context & Scale Math",
        "## Decision",
        "## Alternatives Considered & Rejected",
        "## Consequences & Trade-offs",
        "## Failure & Recovery Plan",
    )

    _HEADER_PATTERN = re.compile(r"^#\s+ADR-\d{3}:", re.MULTILINE)
    _TODO_PATTERN = re.compile(r"\bTODO\b")
    _ALT_ITEM_PATTERN = re.compile(r"^\s*\d+\.\s+\*\*", re.MULTILINE)
    _UNIT_PATTERN = re.compile(
        r"\b\d+(?:\.\d+)?\s*(?:MB|GB|TB|PB|ms|sec|events/sec|eps|%)\b",
        re.IGNORECASE,
    )

    def grade(self, file_path: Path) -> GradeReport:
        if not file_path.exists():
            raise FileNotFoundError(f"ADR file not found: {file_path}")

        text = file_path.read_text(encoding="utf-8")
        passed_checks: list[str] = []
        issues: list[str] = []

        if self._HEADER_PATTERN.search(text):
            passed_checks.append("Valid top-level '# ADR-NNN:' header present")
        else:
            issues.append("Missing top-level '# ADR-NNN: <Title>' header")

        for section in self.REQUIRED_SECTIONS:
            if section in text:
                passed_checks.append(f"Section present: '{section}'")
            else:
                issues.append(f"Missing required section: '{section}'")

        todo_count = len(self._TODO_PATTERN.findall(text))
        if todo_count == 0:
            passed_checks.append("Zero remaining 'TODO' placeholders")
        else:
            issues.append(f"Found {todo_count} unfinished 'TODO' placeholder(s)")

        if "## Alternatives Considered & Rejected" in text:
            alt_section = (
                text.split("## Alternatives Considered & Rejected")[-1]
                .split("## Consequences")[0]
            )
            alt_items = self._ALT_ITEM_PATTERN.findall(alt_section)
        else:
            alt_items = []

        if len(alt_items) >= 2:
            passed_checks.append(
                f"Documented {len(alt_items)} rejected alternatives (>= 2 required)"
            )
        else:
            issues.append(
                f"Only {len(alt_items)} rejected alternative(s) found; minimum 2 required"
            )

        if self._UNIT_PATTERN.search(text):
            passed_checks.append("Quantified scale/latency units detected in math section")
        else:
            issues.append(
                "No quantified storage/throughput/latency units "
                "(GB, TB, ms, events/sec) found"
            )

        total = len(passed_checks) + len(issues)
        score_pct = round((len(passed_checks) / max(1, total)) * 100)
        return GradeReport(
            file_path=file_path,
            passed=len(issues) == 0,
            score_pct=score_pct,
            checks_passed=tuple(passed_checks),
            issues_found=tuple(issues),
        )


class RouletteCliApp:
    """Command-line orchestrator for daily 15-minute architecture drills and ADR grading."""

    def __init__(self) -> None:
        self._repo = InMemoryDataEngRepository()
        self._grader = AdrCompletenessGrader()

    @staticmethod
    def _build_parser() -> argparse.ArgumentParser:
        parser = argparse.ArgumentParser(
            description="Daily Data Engineering Constraint Roulette & ADR Linter CLI"
        )
        parser.add_argument(
            "--tier",
            choices=[t.value for t in DifficultyTier],
            default=None,
            help="Filter scenarios by role tier (entry, mid, senior). Defaults to any tier.",
        )
        parser.add_argument(
            "--constraints",
            type=int,
            default=2,
            help="Number of random adversarial constraints to inject (1-4, default: 2).",
        )
        parser.add_argument(
            "--minutes",
            type=int,
            default=15,
            help="Drill timebox in minutes (minimum: 5, default: 15).",
        )
        parser.add_argument(
            "--seed",
            type=int,
            default=None,
            help="Optional integer seed for reproducible drills.",
        )
        parser.add_argument(
            "--out-dir",
            type=Path,
            default=Path("./adrs"),
            help="Directory to save the scaffolded Markdown ADR template (default: ./adrs).",
        )
        parser.add_argument(
            "--naming",
            choices=["sequential", "drill"],
            default="sequential",
            help="ADR filename format: sequential (001-slug.md) or drill (default: sequential).",
        )
        parser.add_argument(
            "--timer",
            action="store_true",
            help="Start a live terminal countdown timer after generating the drill.",
        )
        parser.add_argument(
            "--grade",
            nargs="+",
            type=Path,
            default=None,
            help="Lint one or more ADR Markdown files for structural completeness.",
        )
        return parser

    def _run_countdown(self, minutes: int) -> None:
        total_seconds = minutes * 60
        print(f"\nTimer started for {minutes} minutes. Press Ctrl+C when finished early.\n")
        try:
            while total_seconds > 0:
                mins, secs = divmod(total_seconds, 60)
                print(f"\r   Remaining Time: {mins:02d}:{secs:02d} ", end="", flush=True)
                time.sleep(1)
                total_seconds -= 1
            print("\n\nTime is up! Run --grade on your ADR file to verify completeness.")
        except KeyboardInterrupt:
            print(
                "\n\nTimer stopped early. "
                "Run --grade on your ADR file to verify completeness!"
            )

    def _handle_grade(self, target_paths: list[Path]) -> None:
        resolved_paths: list[Path] = []
        for path in target_paths:
            raw = str(path)
            if glob.has_magic(raw):
                matches = sorted(Path(p) for p in glob.glob(raw))
                resolved_paths.extend(matches or [path])
            else:
                resolved_paths.append(path)

        all_passed = True
        for path in resolved_paths:
            report = self._grader.grade(path)
            status_label = "PASS" if report.passed else "NEEDS WORK"
            print("=" * 72)
            print(
                f"ADR LINT REPORT: {report.file_path} "
                f"[{status_label} - {report.score_pct}%]"
            )
            print("=" * 72)
            for item in report.checks_passed:
                print(f"  [OK]   {item}")
            for issue in report.issues_found:
                print(f"  [WARN] {issue}")
                all_passed = False

        if not all_passed:
            sys.exit(1)

    def run(self, argv: list[str] | None = None) -> None:
        args = self._build_parser().parse_args(argv)
        if args.grade:
            self._handle_grade(args.grade)
            return

        tier_enum = DifficultyTier(args.tier) if args.tier else None
        writer = AdrScaffoldWriter(args.out_dir, naming_mode=args.naming)
        next_num = writer.detect_next_adr_number()
        session = DrillGenerator(self._repo, seed=args.seed).spin(
            tier=tier_enum,
            num_constraints=max(1, min(args.constraints, 4)),
            duration_minutes=max(5, args.minutes),
            adr_number=next_num,
        )
        adr_path = writer.write_template(session)
        scenario = session.scenario

        print("=" * 72)
        print(f"CONSTRAINT ROULETTE DRILL: {session.session_id} -> ADR-{next_num:03d}")
        print("=" * 72)
        print(f"Target Tier : {scenario.tier.value.upper()}")
        print(f"Scenario    : {scenario.title} ({scenario.domain})")
        print(f"Team & SLA  : {scenario.team_size} | {scenario.read_write_sla}")
        print(
            f"Scale Math  : {scenario.daily_events:,} events/day "
            f"(~{scenario.avg_events_per_sec} eps) | "
            f"{scenario.daily_raw_gb} GB/day | "
            f"{scenario.total_raw_tb} TB ({scenario.retention_days}d)"
        )
        print("\nINJECTED CONSTRAINTS:")
        for idx, constraint in enumerate(session.constraints, start=1):
            print(
                f"  {idx}. [{constraint.code}] ({constraint.category}): "
                f"{constraint.description}"
            )
        print(f"\nADR Scaffold Created -> {adr_path.resolve()}")
        print("=" * 72)

        if args.timer:
            self._run_countdown(session.duration_minutes)


def main() -> None:
    RouletteCliApp().run()


if __name__ == "__main__":
    main()
