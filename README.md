# partition-compactor

Merge the small files inside each partition of a dataset into a few files
close to a target size, and report before/after statistics.

Partitioned datasets (Hive-style directories such as
`date=2026-12-20/region=us-west/`) accumulate many tiny files when data is
appended frequently. Every extra file costs downstream readers metadata
lookups and open/close overhead — the classic "small files problem". This
tool scans a dataset, plans which partitions are worth compacting, merges
their CSV/JSONL files in place, and verifies the result before swapping
anything.

This is a local, standard-library-only implementation of the compaction
concept for learning and portfolio purposes — the same idea that table
formats implement as `OPTIMIZE`/`REWRITE DATA FILES`, scaled down to plain
directories of CSV/JSONL so it runs anywhere with no services or credentials.

## Quickstart

Requires Python 3.10+. No runtime dependencies.

```bash
git clone https://github.com/frankfross/partition-compactor.git
cd partition-compactor

# Generate a demo dataset: 6 partitions, each with 12 tiny CSV files
python examples/make_sample_data.py sample_data

# Look at the damage
python -m partition_compactor scan sample_data --target-bytes 10000

# See what would happen, without changing anything
python -m partition_compactor compact sample_data --target-bytes 10000 --dry-run

# Compact for real
python -m partition_compactor compact sample_data --target-bytes 10000
```

## Example output

```
$ python -m partition_compactor scan sample_data --target-bytes 10000
Dataset: sample_data
  partitions=6  files=72  rows=1,800  size=44.1 KB  avg file=626 B  small files=72
  date=2026-12-18/region=us-east [csv]  files=12  rows=300  size=7.2 KB  avg=616 B  min=608 B  max=628 B  small=100%
  ...
  date=2026-12-20/region=us-west [csv]  files=12  rows=300  size=7.5 KB  avg=640 B  min=629 B  max=656 B  small=100%

$ python -m partition_compactor compact sample_data --target-bytes 10000
Dataset: sample_data  [compaction]
  target file size=9.8 KB  min_files=4
  date=2026-12-18/region=us-east [csv]  compacted: 12 files / 300 rows / 7.2 KB  ->  1 files / 300 rows / 6.5 KB  (avg 616 B -> 6.5 KB, verified=True)
  ...
  date=2026-12-20/region=us-west [csv]  compacted: 12 files / 300 rows / 7.5 KB  ->  1 files / 300 rows / 6.9 KB  (avg 640 B -> 6.9 KB, verified=True)
  TOTAL: 72 files -> 6 files, 1,800 rows (unchanged), avg file 626 B -> 6.7 KB, small files 72 -> 0
```

Running `compact` again is a no-op: every partition is reported as
`skipped` because it is already below `--min-files`.

## Commands

| Command   | What it does |
|-----------|--------------|
| `scan`    | Per-partition statistics: file count, rows, total/avg/min/max file size, small-file ratio |
| `plan`    | Which partitions would be compacted, why, and the estimated file count after |
| `compact` | Merge files in place (`--dry-run` to only report) |

Common options:

- `--target-bytes N` — target output file size (default 1,000,000). A
  lakehouse job would target ~128–512 MB; the default here is small so the
  demo is visible. Output files are at least this size except possibly the
  last one in each partition.
- `--min-files N` — only compact partitions with at least N files
  (default 4).
- `--json` — emit the full report as JSON (for scheduling/alerting).

## Design notes

- **Partitions are directories.** Any directory under the root holding
  `.csv` or `.jsonl` files is one partition, named by its relative path.
  Nested Hive-style layouts work naturally. A directory mixing CSV and JSONL
  is rejected rather than silently merged across formats.
- **Plan, then act.** `plan`/`--dry-run` is a pure read. A partition is
  compacted only when it has at least `--min-files` files *and* merging
  actually reduces the file count (average file below target) — which is
  also what makes re-runs idempotent.
- **Verify before swapping.** Merged output is streamed into a staging
  directory inside the partition, then checked against the inputs: same row
  count and same order-sensitive SHA-256 hash over the records (CSV rows and
  JSON objects are hashed in canonical form, so quoting/key-order
  differences don't cause false alarms). Only after verification are the
  originals moved aside, the staged files moved in, and the originals
  deleted. A failure anywhere before the final cleanup restores the
  originals; a CSV header mismatch across files aborts with originals
  untouched.
- **Records are opaque and order-preserving.** Files are read in sorted name
  order and records are never modified, deduplicated, or re-sorted —
  compaction changes file layout, not data. CSV headers are written once per
  output file.
- **Streaming.** Records are processed one at a time, so memory use does not
  depend on partition size.

### Limitations

- CSV and JSONL only (no Parquet — that needs a binary writer and would add
  a heavy dependency; the layout logic is format-agnostic).
- Single-process, local filesystem. No locking against concurrent writers —
  run it when the dataset is quiescent, as you would a maintenance job.
- Target size is approximated from record lengths while streaming, so output
  files can overshoot the target by up to one record.

## Library use

```python
from pathlib import Path
from partition_compactor import compact_dataset, discover_partitions

for stat in discover_partitions(Path("sample_data")):
    print(stat.partition, stat.file_count, stat.total_rows)

report = compact_dataset(Path("sample_data"), target_bytes=10_000, dry_run=True)
print(report["before"], report["partitions"][0]["action"])
```

## Tests

```bash
pip install pytest
python -m pytest -q   # 17 tests
```

The suite covers partition discovery, planning rules, row/order preservation,
target-size splitting, idempotency, dry-run, JSONL, header-mismatch rollback,
and the CLI.
