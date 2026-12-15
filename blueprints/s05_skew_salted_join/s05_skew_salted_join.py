from abc import ABC, abstractmethod
from dataclasses import dataclass

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class SkewJoinConfig:
    join_key: str = "user_id"
    salt_buckets: int = 50
    skew_row_threshold: int = 100_000


class DistributedJoinStrategy(ABC):
    @abstractmethod
    def execute(self, left_df: DataFrame, right_df: DataFrame) -> DataFrame:
        pass


class IsolatedSaltedSkewJoin(DistributedJoinStrategy):
    """
    Detects hot keys exceeding `skew_row_threshold`, isolates them for N-way salted join,
    and executes a standard un-salted join for normal keys to avoid unnecessary data explosion.
    """

    def __init__(self, spark: SparkSession, config: SkewJoinConfig) -> None:
        self._spark = spark
        self._config = config

    def _detect_hot_keys(self, df: DataFrame) -> list[str]:
        key = self._config.join_key
        hot_rows = (
            df.groupBy(key)
            .count()
            .filter(F.col("count") >= self._config.skew_row_threshold)
            .select(key)
            .collect()
        )
        return [row[key] for row in hot_rows if row[key] is not None]

    def execute(self, left_df: DataFrame, right_df: DataFrame) -> DataFrame:
        key = self._config.join_key
        buckets = self._config.salt_buckets

        # Normalize NULL keys to a sentinel so they don't bypass join/salting
        left_clean = left_df.withColumn(key, F.coalesce(F.col(key), F.lit("__NULL_KEY__")))
        right_clean = right_df.withColumn(key, F.coalesce(F.col(key), F.lit("__NULL_KEY__")))

        hot_keys = self._detect_hot_keys(left_clean)
        if not hot_keys:
            return left_clean.join(right_clean, on=key, how="left")

        hot_keys_lit = F.array([F.lit(k) for k in hot_keys])
        is_hot_left = F.array_contains(hot_keys_lit, F.col(key))
        is_hot_right = F.array_contains(hot_keys_lit, F.col(key))

        # 1. Normal path: un-salted standard join (zero replication overhead)
        left_normal = left_clean.filter(~is_hot_left)
        right_normal = right_clean.filter(~is_hot_right)
        joined_normal = left_normal.join(right_normal, on=key, how="left")

        # 2. Skewed path: distribute left randomly across [0..N-1], explode right [0..N-1]
        left_skewed = left_clean.filter(is_hot_left).withColumn(
            "_salt", (F.rand(seed=42) * buckets).cast("int")
        )
        right_skewed = (
            right_clean.filter(is_hot_right)
            .withColumn("_salt_array", F.sequence(F.lit(0), F.lit(buckets - 1)))
            .withColumn("_salt", F.explode(F.col("_salt_array")))
            .drop("_salt_array")
        )

        joined_skewed = left_skewed.join(
            right_skewed, on=[key, "_salt"], how="left"
        ).drop("_salt")

        return joined_normal.unionByName(joined_skewed)
