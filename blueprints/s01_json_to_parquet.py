### 🔍 Meta-Prompt for Higher-Reasoning Model Audit
> **System Instruction:** Act as a Principal Data Architect and Staff Data Engineering Interviewer at a top-tier tech company. Critically audit the data engineering architecture scenario, scale math, Python OOP reference blueprint, and Architecture Decision Record (ADR) below. Identify any subtle edge cases, flawed assumptions in storage/throughput calculations, anti-patterns in the Python OOP design, or missing failure modes. Provide an upgraded, production-hardened version of the ADR and code if any improvements can be made.

---

# Scenario 1 of 10 [Entry Level]: Raw Log Ingestion & Storage Format Optimization

## 1. The Prompt & Constraints
* **Role Target:** Entry-Level Data Engineer (0–2 Years)
* **Business Context:** An e-commerce startup emits raw JSON clickstream logs from its web servers into an object store (S3/MinIO) every hour. The analytics team queries these raw JSON files directly using DuckDB/Athena, resulting in slow dashboard loads and high scan costs.
* **Scale & Volume:** 
  * `20,000,000` click events per day.
  * Average raw JSON event size: `500 Bytes`.
  * Retention requirement: `365 days` (1 year).
  * Query pattern: Analysts filter by `event_date` and aggregate `user_id` and `page_url` (2 out of 25 fields).
* **Constraints:**
  * Zero budget for managed warehouses (must use open-source/object storage).
  * Ingestion SLA: Hourly batches (latency up to 60 minutes is acceptable).
  * Single-node worker limit: `4 GB RAM` max for the transformation container.

---

## 2. Back-of-the-Envelope Scale Math
* **Daily Raw Ingestion Volume:**
  \[\text{20,000,000 events/day} \times \text{500 Bytes} = 10,000,000,000 \text{ Bytes/day} \approx \mathbf{10\text{ GB/day}}\text{ (or } \mathbf{9.31\text{ GiB/day}}\text{)}\]
* **Hourly Batch Size:**
  \[\frac{10\text{ GB}}{24\text{ hours}} \approx \mathbf{417\text{ MB/hour}}\text{ (raw JSON)}\]
* **Annual Raw Storage (365 Days):**
  \[10\text{ GB/day} \times 365 = \mathbf{3.65\text{ TB/year}}\]
* **Optimized Storage (Parquet + ZSTD Compression, ~5:1 ratio on repetitive JSON keys):**
  \[\frac{3.65\text{ TB}}{5} \approx \mathbf{730\text{ GB/year}}\text{ (}\approx \mathbf{2\text{ GB/day}}\text{, }\approx \mathbf{83\text{ MB/hour}}\text{)}\]
* **Query Scan Reduction (Columnar Pruning):**
  * Reading 2 of 25 columns reduces I/O by ~90% on top of compression: scanning 1 day drops from **10 GB** (full JSON scan) to **~160 MB** (column-pruned Parquet).

---

## 3. Model Answer: Architecture Decision Record (ADR-001)
* **Status:** Accepted
* **Decision:** Convert hourly raw JSON drops into **Hive-partitioned Apache Parquet files** (`year=YYYY/month=MM/day=DD/`) compressed with **ZSTD**, processed via streaming/chunked Python execution (`PyArrow` / `DuckDB`).
* **Alternatives Considered & Rejected:**
  1. *Keep Raw JSON + Gzip:* Gzip is non-splittable and row-oriented; queries still deserialize all 25 fields even when reading 2 columns.
  2. *Load into PostgreSQL:* At 7.3 billion rows/year (3.65 TB raw), a single-node Postgres instance will suffer index bloat, slow analytical scans, and violate the low-cost constraint.
  3. *Partition by `event_hour` or `user_id`:* Partitioning by `hour` creates \(24 \times 365 = 8,760\) tiny ~83 MB files/year (borderline small-file problem), while partitioning by `user_id` causes catastrophic partition explosion. Daily partitioning yields ~2 GB/day split into clean ~256 MB row-group files.
* **Trade-offs & Consequences:**
  * *Gain:* ~80% storage reduction and >95% query I/O reduction.
  * *Loss:* Parquet is immutable; schema evolution requires explicit type casting/merging during conversion.
* **Failure & Recovery Plan:**
  * Write output files atomically using a temporary prefix (`_staging/`) and rename/move only upon checksum verification.
  * Use deterministic output filenames (`part-{hour}.parquet`) so re-running a failed hourly job overwrites cleanly (**idempotency**).

---

## 4. Python OOP Reference Implementation (Memory-Safe Batch Converter)
```python
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
import pyarrow as pa
import pyarrow.json as pj
import pyarrow.parquet as pq


@dataclass(frozen=True)
class IngestionConfig:
    source_path: Path
    target_dir: Path
    partition_date: str
    hour_slot: str
    compression: str = "zstd"
    block_size_bytes: int = 16 * 1024 * 1024  # 16 MB chunks to stay well under 4GB RAM


class StorageConverter(ABC):
    @abstractmethod
    def transform(self) -> Path:
        pass


class JsonToParquetConverter(StorageConverter):
    """Streams raw NDJSON in bounded memory chunks into partitioned Parquet."""

    def __init__(self, config: IngestionConfig, schema: pa.Schema) -> None:
        self._config = config
        self._schema = schema

    def _build_output_path(self) -> Path:
        partition_dir = self._config.target_dir / f"event_date={self._config.partition_date}"
        partition_dir.mkdir(parents=True, exist_ok=True)
        return partition_dir / f"events_hour_{self._config.hour_slot}.parquet"

    def transform(self) -> Path:
        final_path = self._build_output_path()
        staging_path = final_path.with_suffix(".parquet.tmp")

        read_opts = pj.ReadOptions(block_size=self._config.block_size_bytes)
        parse_opts = pj.ParseOptions(explicit_schema=self._schema, unexpected_field_behavior="ignore")

        writer: pq.ParquetWriter | None = None
        try:
            with pj.open_json(self._config.source_path, read_options=read_opts, parse_options=parse_opts) as reader:
                for batch in reader:
                    if writer is None:
                        writer = pq.ParquetWriter(
                            staging_path,
                            schema=self._schema,
                            compression=self._config.compression,
                            use_dictionary=True,
                        )
                    writer.write_batch(batch)
        finally:
            if writer is not None:
                writer.close()

        # Atomic commit for idempotency
        staging_path.replace(final_path)
        return final_path
```
