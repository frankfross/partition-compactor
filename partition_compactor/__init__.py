"""partition-compactor: merge small files inside dataset partitions."""

from .core import (
    DEFAULT_MIN_FILES,
    DEFAULT_TARGET_BYTES,
    CompactionPlan,
    CompactionResult,
    PartitionStat,
    compact_dataset,
    compact_partition,
    dataset_summary,
    discover_partitions,
    plan_compaction,
    plan_partition,
)

__all__ = [
    "DEFAULT_MIN_FILES",
    "DEFAULT_TARGET_BYTES",
    "CompactionPlan",
    "CompactionResult",
    "PartitionStat",
    "compact_dataset",
    "compact_partition",
    "dataset_summary",
    "discover_partitions",
    "plan_compaction",
    "plan_partition",
]

__version__ = "0.1.0"
