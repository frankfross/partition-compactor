"""Core logic for partition-compactor.

The small-files problem: a partitioned dataset (Hive-style directories such
as ``date=2026-12-01/region=us/``) accumulates many tiny CSV/JSONL files from
frequent incremental writes. Every file costs metadata lookups and open/close
overhead for downstream readers, so periodically the files inside each
partition should be merged ("compacted") into a small number of files close
to a target size.

This module implements that locally, with the safety properties a real
compaction job needs:

* **Plan before touching anything** -- ``plan_compaction`` is a pure read.
* **Verify before swapping** -- the merged output is written to a staging
  directory inside the partition and checked (row count and an order-sensitive
  hash of the records) against the inputs before any original file is moved.
* **Atomic-ish swap with rollback** -- originals are moved aside, staged files
  moved in, and only then are the originals deleted. A failure mid-swap
  restores the originals.
* **Idempotent** -- a partition whose files already meet the target is left
  alone, so re-running compaction is a no-op.

Only the standard library is used. Supported formats are CSV (with header)
and JSONL; the record stream is treated as opaque lines/rows, so compaction
never changes record content or order (files are read in sorted name order).
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import shutil
import tempfile
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Iterator, Sequence

SUPPORTED_SUFFIXES = (".csv", ".jsonl")

# Defaults chosen to be visible in a local demo; a real lakehouse job would
# target ~128-512 MB files. Both are configurable from the CLI.
DEFAULT_TARGET_BYTES = 1_000_000
DEFAULT_MIN_FILES = 4


@dataclass
class FileStat:
    path: str
    size_bytes: int
    rows: int


@dataclass
class PartitionStat:
    """Statistics for one partition directory (relative to the dataset root)."""

    partition: str
    format: str
    files: list[FileStat] = field(default_factory=list)

    @property
    def file_count(self) -> int:
        return len(self.files)

    @property
    def total_bytes(self) -> int:
        return sum(f.size_bytes for f in self.files)

    @property
    def total_rows(self) -> int:
        return sum(f.rows for f in self.files)

    @property
    def avg_file_bytes(self) -> float:
        return self.total_bytes / self.file_count if self.file_count else 0.0

    @property
    def min_file_bytes(self) -> int:
        return min((f.size_bytes for f in self.files), default=0)

    @property
    def max_file_bytes(self) -> int:
        return max((f.size_bytes for f in self.files), default=0)

    def small_file_ratio(self, target_bytes: int) -> float:
        """Fraction of files smaller than half the target size."""
        if not self.files:
            return 0.0
        small = sum(1 for f in self.files if f.size_bytes < target_bytes / 2)
        return small / len(self.files)

    def to_dict(self, target_bytes: int = DEFAULT_TARGET_BYTES) -> dict:
        return {
            "partition": self.partition,
            "format": self.format,
            "file_count": self.file_count,
            "total_bytes": self.total_bytes,
            "total_rows": self.total_rows,
            "avg_file_bytes": round(self.avg_file_bytes, 1),
            "min_file_bytes": self.min_file_bytes,
            "max_file_bytes": self.max_file_bytes,
            "small_file_ratio": round(self.small_file_ratio(target_bytes), 3),
        }


@dataclass
class CompactionPlan:
    partition: str
    format: str
    action: str  # "compact" or "skip"
    reason: str
    before: dict
    estimated_files_after: int


@dataclass
class CompactionResult:
    partition: str
    format: str
    action: str  # "compacted", "skipped", or "planned" (dry run)
    reason: str
    before: dict
    after: dict | None = None
    verified: bool = False

    def to_dict(self) -> dict:
        return asdict(self)


# --------------------------------------------------------------------------
# Record IO
# --------------------------------------------------------------------------

def _iter_csv_records(path: Path) -> Iterator[tuple[list[str] | None, list[str]]]:
    """Yield (header, row) pairs; header is yielded with the first row only."""
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        try:
            header = next(reader)
        except StopIteration:
            return
        first = True
        for row in reader:
            if not row:
                continue
            yield (header if first else None), row
            first = False
        if first:
            # Header-only file: surface the header with no row so callers can
            # still learn the schema.
            yield header, []


def _iter_jsonl_records(path: Path) -> Iterator[str]:
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                yield line


def count_rows(path: Path) -> int:
    if path.suffix == ".csv":
        return sum(1 for _header, row in _iter_csv_records(path) if row)
    return sum(1 for _ in _iter_jsonl_records(path))


def _records_hash(paths: Sequence[Path], fmt: str) -> tuple[int, str]:
    """Order-sensitive hash over all records in ``paths`` (sorted order).

    Returns (row_count, hex_digest). CSV rows are hashed in a canonical
    re-serialized form so quoting differences do not matter; JSONL lines are
    hashed after a parse/re-dump round trip with sorted keys for the same
    reason. Compaction is correct only if input and output hashes match.
    """
    digest = hashlib.sha256()
    rows = 0
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    for path in paths:
        if fmt == "csv":
            for _header, row in _iter_csv_records(path):
                if not row:
                    continue
                buffer.seek(0)
                buffer.truncate()
                writer.writerow(row)
                digest.update(buffer.getvalue().encode("utf-8"))
                rows += 1
        else:
            for line in _iter_jsonl_records(path):
                canonical = json.dumps(json.loads(line), sort_keys=True)
                digest.update(canonical.encode("utf-8"))
                digest.update(b"\n")
                rows += 1
    return rows, digest.hexdigest()


# --------------------------------------------------------------------------
# Discovery and statistics
# --------------------------------------------------------------------------

def discover_partitions(root: Path) -> list[PartitionStat]:
    """Find every directory under ``root`` holding CSV/JSONL files.

    Each such directory is one partition; its name is the path relative to
    ``root`` (``"."`` for files directly in the root). A directory mixing CSV
    and JSONL raises ``ValueError`` -- silently merging across formats would
    corrupt the dataset.
    """
    root = Path(root)
    if not root.is_dir():
        raise NotADirectoryError(f"dataset root is not a directory: {root}")

    by_dir: dict[Path, list[Path]] = {}
    for path in sorted(root.rglob("*")):
        if path.is_file() and path.suffix in SUPPORTED_SUFFIXES:
            # Skip our own staging/backup directories if a previous run died.
            if any(part.startswith(".compact-") for part in path.parts):
                continue
            by_dir.setdefault(path.parent, []).append(path)

    partitions: list[PartitionStat] = []
    for directory in sorted(by_dir):
        files = sorted(by_dir[directory])
        suffixes = {f.suffix for f in files}
        if len(suffixes) > 1:
            raise ValueError(
                f"partition {directory} mixes formats {sorted(suffixes)}; "
                "compact each format separately"
            )
        fmt = files[0].suffix.lstrip(".")
        rel = directory.relative_to(root)
        stat = PartitionStat(partition=str(rel), format=fmt)
        for f in files:
            stat.files.append(
                FileStat(path=str(f), size_bytes=f.stat().st_size, rows=count_rows(f))
            )
        partitions.append(stat)
    return partitions


def dataset_summary(partitions: Sequence[PartitionStat], target_bytes: int) -> dict:
    total_files = sum(p.file_count for p in partitions)
    total_bytes = sum(p.total_bytes for p in partitions)
    return {
        "partitions": len(partitions),
        "total_files": total_files,
        "total_bytes": total_bytes,
        "total_rows": sum(p.total_rows for p in partitions),
        "avg_file_bytes": round(total_bytes / total_files, 1) if total_files else 0.0,
        "small_files": sum(
            1
            for p in partitions
            for f in p.files
            if f.size_bytes < target_bytes / 2
        ),
    }


# --------------------------------------------------------------------------
# Planning
# --------------------------------------------------------------------------

def plan_partition(
    stat: PartitionStat,
    target_bytes: int = DEFAULT_TARGET_BYTES,
    min_files: int = DEFAULT_MIN_FILES,
) -> CompactionPlan:
    """Decide whether one partition is worth compacting.

    A partition is compacted when it has at least ``min_files`` files and the
    average file is below the target size (i.e. merging actually reduces the
    file count). Already-compact partitions are skipped, which is what makes
    re-runs idempotent.
    """
    before = stat.to_dict(target_bytes)
    estimated_after = max(1, -(-stat.total_bytes // target_bytes)) if stat.total_bytes else 0

    if stat.file_count < min_files:
        return CompactionPlan(
            stat.partition, stat.format, "skip",
            f"only {stat.file_count} file(s), below min_files={min_files}",
            before, stat.file_count,
        )
    if estimated_after >= stat.file_count:
        return CompactionPlan(
            stat.partition, stat.format, "skip",
            "average file already at/above target size; merging would not "
            "reduce file count",
            before, stat.file_count,
        )
    return CompactionPlan(
        stat.partition, stat.format, "compact",
        f"{stat.file_count} files averaging {stat.avg_file_bytes:,.0f} bytes "
        f"vs target {target_bytes:,} bytes",
        before, estimated_after,
    )


def plan_compaction(
    root: Path,
    target_bytes: int = DEFAULT_TARGET_BYTES,
    min_files: int = DEFAULT_MIN_FILES,
) -> list[CompactionPlan]:
    return [
        plan_partition(stat, target_bytes, min_files)
        for stat in discover_partitions(root)
    ]


# --------------------------------------------------------------------------
# Compaction
# --------------------------------------------------------------------------

def _write_merged(
    inputs: Sequence[Path], staging: Path, fmt: str, target_bytes: int
) -> list[Path]:
    """Stream all input records into staged output files of ~target_bytes.

    A new output file is started once the current one reaches the target, so
    every file except possibly the last is at least ``target_bytes`` (a single
    record larger than the target lands alone in its own file). CSV headers
    must agree across inputs; a mismatch aborts before anything is swapped.
    """
    outputs: list[Path] = []
    suffix = f".{fmt}"

    def open_next() -> tuple[Path, object]:
        path = staging / f"part-{len(outputs):05d}{suffix}"
        outputs.append(path)
        return path, path.open("w", newline="", encoding="utf-8")

    _path, fh = open_next()
    written = 0
    try:
        if fmt == "csv":
            header: list[str] | None = None
            writer = csv.writer(fh, lineterminator="\n")
            for input_path in inputs:
                for file_header, row in _iter_csv_records(input_path):
                    if file_header is not None:
                        if header is None:
                            header = file_header
                            writer.writerow(header)
                            written += len(",".join(header)) + 1
                        elif file_header != header:
                            raise ValueError(
                                f"header mismatch in {input_path}: "
                                f"{file_header} != {header}"
                            )
                    if not row:
                        continue
                    if written >= target_bytes and outputs:
                        fh.close()
                        _path, fh = open_next()
                        writer = csv.writer(fh, lineterminator="\n")
                        writer.writerow(header)
                        written = len(",".join(header)) + 1
                    writer.writerow(row)
                    written += len(",".join(row)) + 1
        else:  # jsonl
            for input_path in inputs:
                for line in _iter_jsonl_records(input_path):
                    if written >= target_bytes:
                        fh.close()
                        _path, fh = open_next()
                        written = 0
                    fh.write(line + "\n")
                    written += len(line) + 1
    finally:
        fh.close()
    return outputs


def compact_partition(
    root: Path,
    stat: PartitionStat,
    target_bytes: int = DEFAULT_TARGET_BYTES,
    min_files: int = DEFAULT_MIN_FILES,
    dry_run: bool = False,
) -> CompactionResult:
    """Compact one partition in place (or only report the plan if dry_run)."""
    plan = plan_partition(stat, target_bytes, min_files)
    if plan.action == "skip":
        return CompactionResult(
            stat.partition, stat.format, "skipped", plan.reason, plan.before,
            after=plan.before, verified=True,
        )
    if dry_run:
        return CompactionResult(
            stat.partition, stat.format, "planned", plan.reason, plan.before,
        )

    partition_dir = Path(root) / stat.partition
    inputs = [Path(f.path) for f in stat.files]
    in_rows, in_hash = _records_hash(inputs, stat.format)

    staging = Path(tempfile.mkdtemp(prefix=".compact-staging-", dir=partition_dir))
    backup = Path(tempfile.mkdtemp(prefix=".compact-backup-", dir=partition_dir))
    try:
        outputs = _write_merged(inputs, staging, stat.format, target_bytes)

        out_rows, out_hash = _records_hash(outputs, stat.format)
        if (out_rows, out_hash) != (in_rows, in_hash):
            raise RuntimeError(
                f"verification failed for {stat.partition}: input "
                f"{in_rows} rows/{in_hash[:12]} != output "
                f"{out_rows} rows/{out_hash[:12]}; originals untouched"
            )

        # Swap: originals aside, staged files in, then drop originals.
        # Any failure before the final cleanup restores the originals.
        moved_in: list[Path] = []
        try:
            for src in inputs:
                os.replace(src, backup / src.name)
            for staged in outputs:
                dest = partition_dir / staged.name
                # A staged name could collide with an input name that was
                # just moved aside -- that is fine, the slot is now free.
                os.replace(staged, dest)
                moved_in.append(dest)
        except BaseException:
            for dest in moved_in:
                dest.unlink(missing_ok=True)
            for saved in backup.iterdir():
                os.replace(saved, partition_dir / saved.name)
            raise
    finally:
        shutil.rmtree(staging, ignore_errors=True)
        shutil.rmtree(backup, ignore_errors=True)

    after_stat = next(
        p for p in discover_partitions(root) if p.partition == stat.partition
    )
    return CompactionResult(
        stat.partition, stat.format, "compacted", plan.reason, plan.before,
        after=after_stat.to_dict(target_bytes), verified=True,
    )


def compact_dataset(
    root: Path,
    target_bytes: int = DEFAULT_TARGET_BYTES,
    min_files: int = DEFAULT_MIN_FILES,
    dry_run: bool = False,
) -> dict:
    """Plan (and optionally run) compaction for every partition under root.

    Returns a JSON-serializable report with before/after dataset summaries
    and one entry per partition.
    """
    root = Path(root)
    partitions = discover_partitions(root)
    before_summary = dataset_summary(partitions, target_bytes)

    results = [
        compact_partition(root, stat, target_bytes, min_files, dry_run)
        for stat in partitions
    ]

    if dry_run:
        after_summary = None
    else:
        after_summary = dataset_summary(discover_partitions(root), target_bytes)

    return {
        "root": str(root),
        "target_bytes": target_bytes,
        "min_files": min_files,
        "dry_run": dry_run,
        "before": before_summary,
        "after": after_summary,
        "partitions": [r.to_dict() for r in results],
    }
