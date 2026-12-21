import csv
import json
from pathlib import Path

import pytest

from partition_compactor import (
    compact_dataset,
    discover_partitions,
    plan_compaction,
)
from partition_compactor.cli import main

HEADER = ["id", "value"]


def write_csv(path: Path, rows, header=HEADER):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(header)
        writer.writerows(rows)


def write_jsonl(path: Path, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "".join(json.dumps(r) + "\n" for r in records), encoding="utf-8"
    )


def make_small_csv_partition(root: Path, partition="date=2026-12-20", files=10, rows_per_file=20):
    rows = []
    for i in range(files):
        file_rows = [(i * rows_per_file + j, f"v{i}-{j}") for j in range(rows_per_file)]
        rows.extend(file_rows)
        write_csv(root / partition / f"part-{i:05d}.csv", file_rows)
    return rows


def read_all_csv(root: Path, partition="date=2026-12-20"):
    rows = []
    for path in sorted((root / partition).glob("*.csv")):
        with path.open(newline="", encoding="utf-8") as fh:
            reader = csv.reader(fh)
            assert next(reader) == HEADER  # exactly one header, first line
            rows.extend(tuple(r) for r in reader)
    return rows


# --- discovery / scan -------------------------------------------------------

def test_discover_nested_hive_partitions(tmp_path):
    make_small_csv_partition(tmp_path, "date=2026-12-19/region=us-west", files=3)
    make_small_csv_partition(tmp_path, "date=2026-12-20/region=us-east", files=5)
    partitions = discover_partitions(tmp_path)
    assert [p.partition for p in partitions] == [
        "date=2026-12-19/region=us-west",
        "date=2026-12-20/region=us-east",
    ]
    assert partitions[1].file_count == 5
    assert partitions[1].total_rows == 100
    assert partitions[1].format == "csv"


def test_discover_rejects_mixed_formats(tmp_path):
    write_csv(tmp_path / "p" / "a.csv", [(1, "x")])
    write_jsonl(tmp_path / "p" / "b.jsonl", [{"id": 1}])
    with pytest.raises(ValueError, match="mixes formats"):
        discover_partitions(tmp_path)


def test_discover_missing_root(tmp_path):
    with pytest.raises(NotADirectoryError):
        discover_partitions(tmp_path / "nope")


def test_empty_dataset(tmp_path):
    assert discover_partitions(tmp_path) == []
    report = compact_dataset(tmp_path)
    assert report["before"]["total_files"] == 0
    assert report["partitions"] == []


# --- planning ---------------------------------------------------------------

def test_plan_skips_few_files(tmp_path):
    make_small_csv_partition(tmp_path, files=2)
    (plan,) = plan_compaction(tmp_path, target_bytes=100_000, min_files=4)
    assert plan.action == "skip"
    assert "min_files" in plan.reason


def test_plan_skips_already_large_files(tmp_path):
    # 4 files, each already bigger than the target: merging gains nothing.
    for i in range(4):
        write_csv(tmp_path / "p" / f"part-{i}.csv",
                  [(j, "x" * 200) for j in range(50)])
    (plan,) = plan_compaction(tmp_path, target_bytes=1_000, min_files=4)
    assert plan.action == "skip"


def test_plan_compacts_many_small_files(tmp_path):
    make_small_csv_partition(tmp_path, files=10)
    (plan,) = plan_compaction(tmp_path, target_bytes=100_000, min_files=4)
    assert plan.action == "compact"
    assert plan.estimated_files_after == 1


# --- compaction -------------------------------------------------------------

def test_compact_merges_and_preserves_rows_and_order(tmp_path):
    expected = [(str(i), v) for i, v in make_small_csv_partition(tmp_path, files=10)]
    report = compact_dataset(tmp_path, target_bytes=100_000, min_files=4)
    (part,) = report["partitions"]
    assert part["action"] == "compacted"
    assert part["verified"] is True
    assert part["before"]["file_count"] == 10
    assert part["after"]["file_count"] == 1
    assert part["after"]["total_rows"] == part["before"]["total_rows"] == 200
    assert read_all_csv(tmp_path) == expected
    assert report["before"]["total_files"] == 10
    assert report["after"]["total_files"] == 1
    assert report["after"]["total_rows"] == 200


def test_compact_respects_target_size(tmp_path):
    make_small_csv_partition(tmp_path, files=10, rows_per_file=100)
    report = compact_dataset(tmp_path, target_bytes=2_000, min_files=4)
    (part,) = report["partitions"]
    # ~1000 rows of ~10 bytes each: several output files, still fewer than 10.
    assert 2 <= part["after"]["file_count"] < 10
    assert part["after"]["total_rows"] == 1000
    assert len(read_all_csv(tmp_path)) == 1000


def test_compact_is_idempotent(tmp_path):
    make_small_csv_partition(tmp_path, files=10)
    compact_dataset(tmp_path, target_bytes=100_000, min_files=4)
    second = compact_dataset(tmp_path, target_bytes=100_000, min_files=4)
    assert second["partitions"][0]["action"] == "skipped"
    assert second["after"]["total_files"] == 1


def test_dry_run_changes_nothing(tmp_path):
    make_small_csv_partition(tmp_path, files=10)
    before = sorted(p.name for p in (tmp_path / "date=2026-12-20").iterdir())
    report = compact_dataset(tmp_path, target_bytes=100_000, dry_run=True)
    assert report["partitions"][0]["action"] == "planned"
    assert report["after"] is None
    after = sorted(p.name for p in (tmp_path / "date=2026-12-20").iterdir())
    assert before == after


def test_compact_jsonl(tmp_path):
    records = [{"id": i, "v": f"v{i}"} for i in range(100)]
    for i in range(10):
        write_jsonl(tmp_path / "p" / f"part-{i:05d}.jsonl", records[i * 10:(i + 1) * 10])
    report = compact_dataset(tmp_path, target_bytes=100_000, min_files=4)
    assert report["partitions"][0]["after"]["file_count"] == 1
    lines = (tmp_path / "p" / "part-00000.jsonl").read_text().splitlines()
    assert [json.loads(line) for line in lines] == records


def test_header_mismatch_aborts_and_keeps_originals(tmp_path):
    for i in range(5):
        header = HEADER if i < 4 else ["id", "other"]
        write_csv(tmp_path / "p" / f"part-{i:05d}.csv", [(i, "x")], header=header)
    with pytest.raises(ValueError, match="header mismatch"):
        compact_dataset(tmp_path, target_bytes=100_000, min_files=4)
    # All five originals still present, no staging leftovers.
    assert sorted(p.name for p in (tmp_path / "p").iterdir()) == [
        f"part-{i:05d}.csv" for i in range(5)
    ]


def test_header_only_and_empty_files(tmp_path):
    for i in range(4):
        write_csv(tmp_path / "p" / f"part-{i:05d}.csv", [(i, "x")] if i else [])
    (tmp_path / "p" / "part-00004.csv").write_text("", encoding="utf-8")
    report = compact_dataset(tmp_path, target_bytes=100_000, min_files=4)
    part = report["partitions"][0]
    assert part["action"] == "compacted"
    assert part["after"]["total_rows"] == 3
    rows = list(csv.reader((tmp_path / "p" / "part-00000.csv").open()))
    assert rows[0] == HEADER
    assert len(rows) == 4  # header + 3 data rows


def test_only_small_partitions_are_touched(tmp_path):
    make_small_csv_partition(tmp_path, "date=2026-12-19", files=2)
    make_small_csv_partition(tmp_path, "date=2026-12-20", files=10)
    report = compact_dataset(tmp_path, target_bytes=100_000, min_files=4)
    actions = {p["partition"]: p["action"] for p in report["partitions"]}
    assert actions == {"date=2026-12-19": "skipped", "date=2026-12-20": "compacted"}
    assert report["after"]["total_files"] == 3


# --- CLI --------------------------------------------------------------------

def test_cli_scan_plan_compact(tmp_path, capsys):
    make_small_csv_partition(tmp_path, files=10)
    assert main(["scan", str(tmp_path)]) == 0
    assert "files=10" in capsys.readouterr().out

    assert main(["plan", str(tmp_path), "--target-bytes", "100000"]) == 0
    assert "compact" in capsys.readouterr().out

    assert main(["compact", str(tmp_path), "--target-bytes", "100000",
                 "--dry-run"]) == 0
    assert "DRY RUN" in capsys.readouterr().out
    assert len(list((tmp_path / "date=2026-12-20").glob("*.csv"))) == 10

    assert main(["compact", str(tmp_path), "--target-bytes", "100000",
                 "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["after"]["total_files"] == 1
    assert report["before"]["total_rows"] == report["after"]["total_rows"]


def test_cli_missing_root_returns_error(tmp_path, capsys):
    assert main(["scan", str(tmp_path / "nope")]) == 1
    assert "error:" in capsys.readouterr().err
