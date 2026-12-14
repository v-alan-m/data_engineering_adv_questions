from pathlib import Path
import pytest
from tools.constraint_roulette import (
    AdrCompletenessGrader,
    AdrScaffoldWriter,
    DifficultyTier,
    DrillGenerator,
    InMemoryDataEngRepository,
)

def test_drill_generator_deterministic_seed_and_incompatibility() -> None:
    repo = InMemoryDataEngRepository()
    gen_a = DrillGenerator(repo, seed=42)
    gen_b = DrillGenerator(repo, seed=42)
    session_a = gen_a.spin(tier=DifficultyTier.SENIOR, num_constraints=3, adr_number=11)
    session_b = gen_b.spin(tier=DifficultyTier.SENIOR, num_constraints=3, adr_number=11)
    assert session_a.scenario.scenario_id == session_b.scenario.scenario_id
    assert session_a.constraints == session_b.constraints
    codes = {c.code for c in session_a.constraints}
    assert not ({"C-LATENCY-5M", "C-BATCH-ONLY"}.issubset(codes))

def test_sequential_adr_numbering_auto_detection(tmp_path: Path) -> None:
    (tmp_path / "001-existing-topic.md").write_text("# ADR-001: Test\n", encoding="utf-8")
    (tmp_path / "010-tenth-topic.md").write_text("# ADR-010: Test\n", encoding="utf-8")
    writer = AdrScaffoldWriter(tmp_path, naming_mode="sequential")
    assert writer.detect_next_adr_number() == 11
    repo = InMemoryDataEngRepository()
    session = DrillGenerator(repo, seed=7).spin(tier=DifficultyTier.MID, adr_number=11)
    created_path = writer.write_template(session)
    assert created_path.name.startswith("011-")
    assert "# ADR-011:" in created_path.read_text(encoding="utf-8")

def test_adr_completeness_grader_flags_todos_and_passes_clean_doc(tmp_path: Path) -> None:
    repo = InMemoryDataEngRepository()
    writer = AdrScaffoldWriter(tmp_path)
    session = DrillGenerator(repo, seed=1).spin(tier=DifficultyTier.ENTRY, adr_number=1)
    draft_path = writer.write_template(session)
    grader = AdrCompletenessGrader()
    draft_report = grader.grade(draft_path)
    assert draft_report.passed is False
    assert any("TODO" in issue for issue in draft_report.issues_found)
    completed_text = draft_path.read_text(encoding="utf-8").replace("TODO", "Use ZSTD Parquet at 10 GB/day")
    draft_path.write_text(completed_text, encoding="utf-8")
    final_report = grader.grade(draft_path)
    assert final_report.passed is True
    assert final_report.score_pct == 100
