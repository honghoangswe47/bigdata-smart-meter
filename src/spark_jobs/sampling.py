"""WBS 2.4.2: Stream sampling (deterministic hash-by-meter & reservoir sampling).

Two complementary strategies:
1. Hash-by-meter (`sample_hash_by_meter`): Stateless, streaming-safe, deterministic
   selection using Spark's `pmod(xxhash64(meter_id), buckets) < threshold`. Keeps
   complete per-meter time series for the sampled cohort of meters.
2. Reservoir sampling (`sample_reservoir_batch` & `StreamingReservoirTracker`):
   Uniform fixed-size sample of k records for bounded-memory exploratory analysis.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, functions as F

from src.common.rules import (
    DEFAULT_HASH_BUCKETS,
    DEFAULT_RESERVOIR_SIZE,
    DEFAULT_SAMPLE_RATE,
    ReservoirSampler,
)


def sample_hash_by_meter(
    df: DataFrame,
    sample_rate: float = DEFAULT_SAMPLE_RATE,
    buckets: int = DEFAULT_HASH_BUCKETS,
) -> DataFrame:
    """Deterministically sample a fraction of meters while keeping all readings per chosen meter."""
    if not (0.0 <= sample_rate <= 1.0):
        raise ValueError(f"sample_rate must be in [0, 1], got {sample_rate}")
    if buckets <= 0:
        raise ValueError(f"buckets must be positive, got {buckets}")

    threshold = int(round(sample_rate * buckets))
    # pmod guarantees a non-negative bucket in [0, buckets - 1] even for Long.MIN_VALUE hashes
    bucket_col = F.pmod(F.xxhash64(F.col("meter_id")), F.lit(buckets))
    return (
        df.filter(bucket_col < F.lit(threshold))
        .withColumn("sample_method", F.lit("hash_by_meter"))
        .withColumn("sample_rate", F.lit(float(sample_rate)))
    )


def sample_reservoir_batch(
    batch_df: DataFrame,
    k: int = DEFAULT_RESERVOIR_SIZE,
    seed: int = 42,
) -> DataFrame:
    """Uniform random k-item sample over a static DataFrame or foreachBatch micro-batch."""
    if k < 1:
        raise ValueError(f"Reservoir size k must be >= 1, got {k}")
    return (
        batch_df.withColumn("_rand_key", F.rand(seed))
        .orderBy(F.col("_rand_key"))
        .limit(k)
        .drop("_rand_key")
        .withColumn("sample_method", F.lit("reservoir"))
        .withColumn("sample_rate", F.lit(None).cast("double"))
    )


class StreamingReservoirTracker:
    """Maintains a cross-batch uniform reservoir (Algorithm R) inside foreachBatch."""

    def __init__(self, k: int = DEFAULT_RESERVOIR_SIZE, seed: int = 42) -> None:
        self._sampler = ReservoirSampler(k=k, seed=seed)

    @property
    def seen_count(self) -> int:
        return self._sampler.seen_count

    def update_from_batch(self, batch_df: DataFrame) -> list[dict]:
        """Ingest a micro-batch (only sampled/projected cols) and return current reservoir rows."""
        rows = [row.asDict(recursive=True) for row in batch_df.toLocalIterator()]
        self._sampler.add_many(rows)
        return self._sampler.sample


def apply_sampling(
    df: DataFrame,
    method: str = "hash",
    sample_rate: float = DEFAULT_SAMPLE_RATE,
    buckets: int = DEFAULT_HASH_BUCKETS,
    reservoir_size: int = DEFAULT_RESERVOIR_SIZE,
    seed: int = 42,
) -> DataFrame:
    """Dispatch to hash-by-meter (streaming & batch) or batch reservoir sampling."""
    if method == "hash":
        return sample_hash_by_meter(df, sample_rate=sample_rate, buckets=buckets)
    if method == "reservoir":
        if df.isStreaming:
            raise ValueError(
                "Reservoir sampling requires a bounded micro-batch; call sample_reservoir_batch "
                "inside foreachBatch or use method='hash' on unbounded streams."
            )
        return sample_reservoir_batch(df, k=reservoir_size, seed=seed)
    raise ValueError(f"Unsupported sample method: {method!r}. Expected 'hash' or 'reservoir'.")
