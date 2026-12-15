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
            writer = pq.ParquetWriter(
                staging_path,
                schema=self._schema,
                compression=self._config.compression,
                use_dictionary=True,
            )
            if self._config.source_path.stat().st_size > 0:
                with pj.open_json(
                    self._config.source_path, read_options=read_opts, parse_options=parse_opts
                ) as reader:
                    for batch in reader:
                        writer.write_batch(batch)
        except Exception:
            if writer is not None:
                writer.close()
                writer = None
            staging_path.unlink(missing_ok=True)
            raise
        finally:
            if writer is not None:
                writer.close()

        # Atomic commit for idempotency
        staging_path.replace(final_path)
        return final_path
