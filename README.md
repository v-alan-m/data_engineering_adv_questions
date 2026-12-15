# Data Engineering Architecture Lab (`de-architecture-lab`)

Open-source Data Engineering architecture drills (`tools/constraint_roulette.py`), Architecture Decision Records (`adrs/`), Python OOP blueprints (`blueprints/`), and an optional Docker Compose local infrastructure lab (`docker-compose.yml`).

---

## Option 1: Running Without Docker (Local Python Only)

### Prerequisites
- **Python 3.11+**
- *(Optional)* **Java JDK** only if you want to run the PySpark blueprint (`blueprints/s05_skew_salted_join/s05_skew_salted_join.py`): **JDK 17+** for PySpark 4.x (recommended), or **JDK 8/11** if pinning `pyspark<4.0`. Ensure `JAVA_HOME` points to that JDK if multiple Java versions are installed.

### Steps

1. **Create and activate a virtual environment:**
   - **Windows (PowerShell):**
     ```powershell
     python -m venv .venv
     .\.venv\Scripts\Activate.ps1
     ```
   - **macOS / Linux:**
     ```bash
     python3 -m venv .venv
     source .venv/bin/activate
     ```

2. **Install Python dependencies:**
   ```bash
   python -m pip install -r requirements.txt
   ```
   *(Alternatively, install via `pyproject.toml`: `python -m pip install -e ".[dev]"`)*

   If you also want to run the Spark skew-join blueprint (`s05_skew_salted_join`), install PySpark:
   ```bash
   # Requires Java 17+ (installs latest PySpark 4.x)
   python -m pip install "pyspark>=3.5.0"

   # If using Java 8 or 11 instead, pin PySpark 3.5.x:
   python -m pip install "pyspark>=3.5.0,<4.0"
   ```

3. **Run the Constraint Roulette CLI:**
   ```bash
   # Random 15-minute drill with a live countdown timer
   python tools/constraint_roulette.py --timer

   # Senior-only drill with 3 stacked constraints and a 20-minute timebox
   python tools/constraint_roulette.py --tier senior --constraints 3 --minutes 20 --timer

   # Reproducible drill with a fixed seed
   python tools/constraint_roulette.py --tier mid --seed 42
   ```

4. **Grade / lint your ADR files:**
   ```bash
   python tools/constraint_roulette.py --grade adrs/001-raw-log-ingestion-storage-format.md
   ```
   *(Or with `make`: `make grade`)*

5. **Run the unit tests and linter:**
   ```bash
   python -m pytest -v tests/
   python -m ruff check tools/ blueprints/ tests/
   ```

### What Is the Difference When Running Without Docker?
Running without Docker executes the **entire existing Python codebase** — the Constraint Roulette CLI, ADR completeness grader, all 10 Python OOP blueprints, and the full `pytest` test suite — purely locally and in-process using lightweight libraries (`duckdb`, `pyarrow`, `cryptography`, and in-memory state stores).

However, **no backing data engineering infrastructure services are started**:
- There is no local S3-compatible object store (MinIO), relational OLTP database with logical replication (Postgres), message broker (Kafka), or in-memory cache/feature store (Valkey).
- You get fast, zero-overhead setup with minimal RAM/CPU usage, which is ideal for architecture drills, ADR writing/grading, and blueprint unit testing, **but you cannot run live end-to-end integration experiments** (such as reading real Postgres WAL/CDC streams, publishing/consuming Kafka topics, writing to S3 medallion buckets, or caching features in Valkey).

---

## Option 2: Running With Docker (Full Local Data Engineering Lab + Python)

> **Note:** This repository does not use a `Dockerfile` to containerize the Python code. Instead, `docker-compose.yml` provisions the local data infrastructure services on exposed `localhost` ports while you run the Python CLI, blueprints, tests, and custom lab scripts on your host machine.

### Prerequisites
- **Docker Desktop** (or Docker Engine + Docker Compose v2)
- **Python 3.11+** on your host machine

### Steps

1. **Create your local `.env` file from the template:**
   - **Windows (PowerShell):**
     ```powershell
     Copy-Item .env.example .env
     ```
   - **macOS / Linux:**
     ```bash
     cp .env.example .env
     ```
   Open `.env` and update the placeholder passwords (`MINIO_ROOT_PASSWORD`, `POSTGRES_PASSWORD`) before starting the stack.

2. **Start the local infrastructure stack:**
   ```bash
   docker compose up -d
   ```
   *(Or with `make`: `make up`)*

3. **Verify the containers are running and healthy:**
   ```bash
   docker compose ps
   ```
   This starts the following local services:
   - **MinIO (S3-compatible Object Storage):** API on `http://localhost:9000` | Web Console on `http://localhost:9001` (`minio-init` automatically creates `bronze`, `silver`, `gold`, and `quarantine` buckets)
   - **PostgreSQL 16 (OLTP + Logical CDC):** `localhost:5432` (database `oltp_source` by default, configured with `wal_level=logical` and seeded via `infra/postgres/init.sql` with `customers`, `loan_applications`, `user_encryption_keys`, `erasure_audit_log`, and publication `de_cdc_pub`)
   - **Apache Kafka 3.8 (KRaft mode):** `localhost:9092`
   - **Valkey 8 (Redis-compatible cache/feature store):** `localhost:6379`

   > **Security Note:** `docker-compose.yml` does not store hardcoded passwords — it requires `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `POSTGRES_USER`, and `POSTGRES_PASSWORD` from your local `.env` file (which is ignored by `.gitignore`). Never commit `.env` or reuse local credentials in staging/production.

4. **Set up your Python environment and install dependencies (if not already done):**
   - **Windows (PowerShell):**
     ```powershell
     python -m venv .venv
     .\.venv\Scripts\Activate.ps1
     python -m pip install -r requirements.txt
     ```
   - **macOS / Linux:**
     ```bash
     python3 -m venv .venv
     source .venv/bin/activate
     python -m pip install -r requirements.txt
     ```
   `requirements.txt` includes the Python client libraries (`psycopg[binary]`, `kafka-python-ng`, `redis`) needed to connect to the Docker services.

5. **Run the project tools, tests, or your own integration pipelines:**
   ```bash
   python tools/constraint_roulette.py --tier senior --timer
   python -m pytest -v tests/
   ```
   You can now also write and run live scripts (for example in `workspace/`) that connect to Postgres (`localhost:5432`), Kafka (`localhost:9092`), MinIO (`localhost:9000`), and Valkey (`localhost:6379`).

6. **Stop and clean up containers when finished:**
   ```bash
   # Stop containers while keeping persisted Docker volumes (minio_data, pg_data)
   docker compose down

   # Stop containers AND delete persisted volumes for a fresh reset
   docker compose down -v
   ```
   *(Or with `make`: `make down`, which runs `docker compose down -v`)*

### What Is the Difference When Running With Docker?
Running with Docker gives you **everything from the local Python workflow plus a real, networked multi-service data engineering sandbox**:
- You can extend the blueprints or build hands-on prototypes against real external systems: S3 medallion buckets in MinIO, PostgreSQL logical WAL replication/CDC tables (`de_cdc_pub`), live Kafka topics, and a Valkey feature store.
- Persisted Docker volumes (`minio_data`, `pg_data`) keep state across container restarts until you explicitly run `docker compose down -v`.
- The trade-off is higher local resource usage (RAM, CPU, disk space) and requiring Docker to be installed and running — while the built-in CLI (`tools/constraint_roulette.py`), existing blueprints, and `tests/` suite themselves still execute identically in-process on your host and do not require Docker to pass.

---

## Command Reference: What to Run, When, and Why (`python -m` Guide)

Use this quick-reference matrix to see which commands are required **every time** vs. **only under certain scenarios**, and where `python -m <module>` matters.

| Scenario / Goal | Command | When to Run | Notes / Why `python -m`? |
| :--- | :--- | :--- | :--- |
| **Create virtual environment** | `python -m venv .venv` | One-time setup (or when recreating `.venv`) | Always use `python -m venv` so the environment matches your target Python 3.11+ interpreter. |
| **Install project dependencies** | `python -m pip install -r requirements.txt` | Initial setup & whenever `requirements.txt` changes | Prefer `python -m pip` over bare `pip` (especially on Windows) so packages always install into the active interpreter/venv. |
| **Install optional PySpark** | `python -m pip install "pyspark>=3.5.0"` | Conditional — only if running `s05_skew_salted_join` | Requires a local Java JDK (**JDK 17+** for PySpark 4.x, or pin `"pyspark>=3.5.0,<4.0"` for JDK 8/11); not needed for the CLI, tests, or the other 9 blueprints. |
| **Run full test suite** | `python -m pytest -v tests/` | Recommended on every test run | `pyproject.toml` already configures `pythonpath = ["."]`, so bare `pytest` works when `.venv` is active; `python -m pytest` is still recommended on Windows/multi-Python setups so tests always run against the active interpreter. |
| **Run a single test file or blueprint** | `python -m pytest -v tests/test_blueprints_senior.py` or `python -m pytest -v tests/ -k s08` | Conditional — when iterating on a specific blueprint or test | Same `python -m pytest` best practice applies. |
| **Lint Python code** | `python -m ruff check tools/ blueprints/ tests/` | Before committing or after code edits | `python -m ruff` avoids `ruff: command not found` if your venv's `Scripts/` or `bin/` folder is not on `PATH` (bare `ruff` works when the venv is active). |
| **Start an architecture drill** | `python tools/constraint_roulette.py --tier senior --timer` *(or `python -m tools.constraint_roulette --tier senior --timer`)* | Daily / on demand | Both forms work from the repo root. Add `--help` to see all flags (`--tier`, `--constraints`, `--minutes`, `--seed`, `--out-dir`, `--naming`, `--timer`). |
| **Grade a single ADR** | `python tools/constraint_roulette.py --grade adrs/001-raw-log-ingestion-storage-format.md` | After writing or editing an ADR | Runs the structural completeness linter against one file. |
| **Grade all ADRs at once** | `python tools/constraint_roulette.py --grade adrs/*.md` | Conditional — bulk-checking all ADRs | Wildcard expansion is built into `--grade`, so `adrs/*.md` works identically in Command Prompt (`cmd.exe`), PowerShell, Git Bash, macOS, and Linux. |
| **Validate Docker Compose + `.env`** | `docker compose config` | Conditional — Docker only (before first start or after editing `.env` / `docker-compose.yml`) | Catches missing `.env` variables or YAML syntax issues before launching containers. |
| **Start / check / stop Docker lab** | `docker compose up -d` / `docker compose ps` / `docker compose down` / `docker compose down -v` | Conditional — Docker only | Use `down` to preserve MinIO/Postgres data volumes, or `down -v` for a clean wipe. |

### Quick Rule of Thumb: When to Use `python -m`
- **Best practice everywhere (`python -m venv`, `python -m pip`, `python -m pytest`, `python -m ruff`):** Safe to use all the time; prevents subtle Windows/multi-Python `PATH` bugs where bare `pip`, `pytest`, or `ruff` invokes the wrong Python installation. (`pyproject.toml` sets `pythonpath = ["."]`, so bare `pytest` also works when `.venv` is active.)
- **Interchangeable (`python tools/constraint_roulette.py` vs. `python -m tools.constraint_roulette`):** Use whichever you prefer when running from the repository root.

---

## Running Exercises: All Exercise Types & Modes

Every exercise type in this repository and one copy-pasteable command for each supported mode:

### 1. Constraint Roulette Architecture Drills (`tools/constraint_roulette.py`)
```bash
# Default random 15-minute drill across any tier (entry, mid, senior) with live timer
python tools/constraint_roulette.py --timer

# Tier-filtered drill with custom constraint count (1-4) and timebox (min 5m)
python tools/constraint_roulette.py --tier senior --constraints 3 --minutes 20 --timer

# Reproducible drill using a fixed seed (share seed for peer mock interviews)
python tools/constraint_roulette.py --tier mid --seed 42

# Custom output directory + timestamped drill filename (instead of sequential 001-slug.md) without timer
python tools/constraint_roulette.py --tier entry --constraints 1 --out-dir ./workspace/my_adrs --naming drill

# Equivalent module invocation (or Makefile shortcut for timed senior drill)
python -m tools.constraint_roulette --tier senior --timer
make drill
```

### 2. ADR Completeness Grading (`adrs/*.md`)
```bash
# Grade a single ADR file
python tools/constraint_roulette.py --grade adrs/001-raw-log-ingestion-storage-format.md

# Grade multiple specific ADR files
python tools/constraint_roulette.py --grade adrs/001-raw-log-ingestion-storage-format.md adrs/008-gdpr-crypto-shredding-lakehouse-erasure.md

# Grade all ADRs at once (built-in wildcard expansion works on Windows cmd, PowerShell, macOS, and Linux)
python tools/constraint_roulette.py --grade adrs/*.md

# Makefile shortcut (grades all ADRs)
make grade
```

### 3. Python OOP Blueprints (`blueprints/s01_*` – `s04_*`, `s06_*` – `s10_*`)
> Blueprint files are reusable library modules (no `__main__` CLI). Run them via `pytest` or import them from your own scripts in `workspace/`.

```bash
# Run all blueprint + CLI unit tests
python -m pytest -v tests/

# Run by difficulty suite (Entry/Mid blueprints, Senior blueprints, or CLI)
python -m pytest -v tests/test_blueprints_entry_mid.py
python -m pytest -v tests/test_blueprints_senior.py
python -m pytest -v tests/test_constraint_roulette.py

# Run a single blueprint exercise by keyword (-k) or exact test node ID
python -m pytest -v tests/ -k s08
python -m pytest -v tests/test_blueprints_senior.py::test_s08_crypto_shredding_erases_pii_and_preserves_financials

# Lint all Python code (tools, blueprints, tests)
python -m ruff check tools/ blueprints/ tests/

# Makefile shortcuts
make test
make lint
```

### 4. Optional PySpark Blueprint (`blueprints/s05_skew_salted_join`)
> `s05_skew_salted_join` is excluded from the default `pytest` suite because PySpark + Java JDK are optional. After installing `pyspark` and a compatible JDK, run it in local Spark mode:

```bash
python -c "from pyspark.sql import SparkSession; from blueprints.s05_skew_salted_join.s05_skew_salted_join import IsolatedSaltedSkewJoin, SkewJoinConfig; spark = SparkSession.builder.master('local[2]').appName('s05-demo').getOrCreate(); left = spark.createDataFrame([('hot', 1), ('hot', 2), ('cold', 3)], ['user_id', 'imp']); right = spark.createDataFrame([('hot', 'click'), ('cold', 'click')], ['user_id', 'act']); IsolatedSaltedSkewJoin(spark, SkewJoinConfig(salt_buckets=4, skew_row_threshold=2)).execute(left, right).show(); spark.stop()"
```

### 5. Optional Docker-Backed Integration Exercises (`docker-compose.yml` + `workspace/`)
```bash
# Validate .env and compose configuration, then start MinIO, Postgres (CDC), Kafka, and Valkey
docker compose config
docker compose up -d
docker compose ps

# Run a custom host-side integration script against localhost services (Postgres 5432, Kafka 9092, MinIO 9000, Valkey 6379)
python workspace/<your_lab_script>.py

# Stop containers (keep volumes) or stop and wipe all volumes for a fresh reset
docker compose down
docker compose down -v

# Makefile shortcuts (start stack / stop and wipe volumes)
make up
make down
```

---

### 🔍 System Prompt for Higher-Reasoning Model Audit & Extension
System Instruction: Act as a Principal Software Architect and Staff Data Engineering Mentor. Critically audit the Python OOP CLI application (`constraint_roulette.py`) above across four dimensions:

1. **Object-Oriented Design & Extensibility:** Evaluate the SOLID adherence, separation of concerns (`ScenarioRepository`, `DrillGenerator`, `AdrScaffoldWriter`, `RouletteCliApp`), type safety, and extensibility for loading external JSON/YAML scenario banks from a Git repository.
2. **Constraint Compatibility Graph & Domain Realism:** Identify any subtle logical contradictions between scenarios and constraints (e.g., pairing a 50,000 events/day scenario with a 10x flash-skew constraint where scale remains trivial, or pairing `C-SOVEREIGN-EU` with a non-EU scenario) and propose a constraint-scoring or tag-affinity rules engine.
3. **Interactive Self-Grading & AI Evaluation Hook:** Extend the CLI with a `--grade <adr_file_path>` subcommand that parses a completed Markdown ADR, verifies structural completeness (scale math formulas present, >= 2 rejected alternatives, explicit trade-offs, and failure recovery steps), and outputs a ready-to-paste rubric prompt for an LLM interviewer to score the candidate's response from 1 to 5.
4. **Unit Testing & Edge Cases:** Provide a clean `pytest` test suite covering deterministic seeding, incompatible constraint filtering, path traversal/slug sanitization, and CLI argument validation.
