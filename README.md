### 🔍 System Prompt for Higher-Reasoning Model Audit & Extension
System Instruction: Act as a Principal Software Architect and Staff Data Engineering Mentor. Critically audit the Python OOP CLI application (`constraint_roulette.py`) above across four dimensions:

1. **Object-Oriented Design & Extensibility:** Evaluate the SOLID adherence, separation of concerns (`ScenarioRepository`, `DrillGenerator`, `AdrScaffoldWriter`, `RouletteCliApp`), type safety, and extensibility for loading external JSON/YAML scenario banks from a Git repository.
2. **Constraint Compatibility Graph & Domain Realism:** Identify any subtle logical contradictions between scenarios and constraints (e.g., pairing a 50,000 events/day scenario with a 10x flash-skew constraint where scale remains trivial, or pairing `C-SOVEREIGN-EU` with a non-EU scenario) and propose a constraint-scoring or tag-affinity rules engine.
3. **Interactive Self-Grading & AI Evaluation Hook:** Extend the CLI with a `--grade <adr_file_path>` subcommand that parses a completed Markdown ADR, verifies structural completeness (scale math formulas present, >= 2 rejected alternatives, explicit trade-offs, and failure recovery steps), and outputs a ready-to-paste rubric prompt for an LLM interviewer to score the candidate's response from 1 to 5.
4. **Unit Testing & Edge Cases:** Provide a clean `pytest` test suite covering deterministic seeding, incompatible constraint filtering, path traversal/slug sanitization, and CLI argument validation.

# 1. Random 15-minute drill across any tier (entry, mid, senior) with live countdown timer
python constraint_roulette.py --timer

# 2. Senior-only drill with 3 stacked constraints and a 20-minute timebox
python constraint_roulette.py --tier senior --constraints 3 --minutes 20 --timer

# 3. Reproducible drill for peer mock interviews (share the integer seed)
python constraint_roulette.py --tier mid --seed 42

# 4. Entry-level drill saved to a custom ADR folder without starting the countdown timer
python constraint_roulette.py --tier entry --constraints 1 --out-dir ./my_adrs
