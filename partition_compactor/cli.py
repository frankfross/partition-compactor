"""Command-line interface: scan, plan, and compact a partitioned dataset."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .core import (
    DEFAULT_MIN_FILES,
    DEFAULT_TARGET_BYTES,
    compact_dataset,
    dataset_summary,
    discover_partitions,
    plan_compaction,
)


def _fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if abs(n) < 1024 or unit == "GB":
            return f"{n:,.1f} {unit}" if unit != "B" else f"{int(n):,} B"
        n /= 1024
    return f"{n:,.1f} GB"


def _print_scan(root: Path, target_bytes: int) -> None:
    partitions = discover_partitions(root)
    summary = dataset_summary(partitions, target_bytes)
    print(f"Dataset: {root}")
    print(
        f"  partitions={summary['partitions']}  files={summary['total_files']}  "
        f"rows={summary['total_rows']:,}  size={_fmt_bytes(summary['total_bytes'])}  "
        f"avg file={_fmt_bytes(summary['avg_file_bytes'])}  "
        f"small files={summary['small_files']}"
    )
    for stat in partitions:
        print(
            f"  {stat.partition} [{stat.format}]  files={stat.file_count}  "
            f"rows={stat.total_rows:,}  size={_fmt_bytes(stat.total_bytes)}  "
            f"avg={_fmt_bytes(stat.avg_file_bytes)}  "
            f"min={_fmt_bytes(stat.min_file_bytes)}  "
            f"max={_fmt_bytes(stat.max_file_bytes)}  "
            f"small={stat.small_file_ratio(target_bytes):.0%}"
        )


def _print_report(report: dict) -> None:
    before, after = report["before"], report["after"]
    mode = "DRY RUN (nothing changed)" if report["dry_run"] else "compaction"
    print(f"Dataset: {report['root']}  [{mode}]")
    print(
        f"  target file size={_fmt_bytes(report['target_bytes'])}  "
        f"min_files={report['min_files']}"
    )
    for part in report["partitions"]:
        b = part["before"]
        line = (
            f"  {part['partition']} [{part['format']}]  {part['action']}: "
            f"{b['file_count']} files / {b['total_rows']:,} rows / "
            f"{_fmt_bytes(b['total_bytes'])}"
        )
        if part["after"] and part["action"] == "compacted":
            a = part["after"]
            line += (
                f"  ->  {a['file_count']} files / {a['total_rows']:,} rows / "
                f"{_fmt_bytes(a['total_bytes'])}"
                f"  (avg {_fmt_bytes(b['avg_file_bytes'])} -> "
                f"{_fmt_bytes(a['avg_file_bytes'])}, verified={part['verified']})"
            )
        else:
            line += f"  ({part['reason']})"
        print(line)
    if after is not None:
        print(
            f"  TOTAL: {before['total_files']} files -> {after['total_files']} files, "
            f"{before['total_rows']:,} rows (unchanged), "
            f"avg file {_fmt_bytes(before['avg_file_bytes'])} -> "
            f"{_fmt_bytes(after['avg_file_bytes'])}, "
            f"small files {before['small_files']} -> {after['small_files']}"
        )
    else:
        planned = sum(1 for p in report["partitions"] if p["action"] == "planned")
        print(f"  TOTAL: {before['total_files']} files, {planned} partition(s) to compact")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="partition-compactor",
        description="Merge small files inside each partition of a dataset "
        "and report before/after statistics.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument("root", type=Path, help="dataset root directory")
        p.add_argument(
            "--target-bytes", type=int, default=DEFAULT_TARGET_BYTES,
            help=f"target output file size in bytes (default {DEFAULT_TARGET_BYTES:,})",
        )
        p.add_argument("--json", action="store_true", help="emit JSON instead of text")

    scan = sub.add_parser("scan", help="report per-partition file statistics")
    add_common(scan)

    plan = sub.add_parser("plan", help="show which partitions would be compacted")
    add_common(plan)
    plan.add_argument("--min-files", type=int, default=DEFAULT_MIN_FILES)

    compact = sub.add_parser("compact", help="compact partitions in place")
    add_common(compact)
    compact.add_argument("--min-files", type=int, default=DEFAULT_MIN_FILES)
    compact.add_argument(
        "--dry-run", action="store_true",
        help="report the plan without modifying any files",
    )

    args = parser.parse_args(argv)
    if args.target_bytes <= 0:
        parser.error("--target-bytes must be positive")

    try:
        if args.command == "scan":
            if args.json:
                partitions = discover_partitions(args.root)
                print(json.dumps({
                    "root": str(args.root),
                    "summary": dataset_summary(partitions, args.target_bytes),
                    "partitions": [p.to_dict(args.target_bytes) for p in partitions],
                }, indent=2))
            else:
                _print_scan(args.root, args.target_bytes)
        elif args.command == "plan":
            plans = plan_compaction(args.root, args.target_bytes, args.min_files)
            if args.json:
                print(json.dumps([
                    {
                        "partition": p.partition, "format": p.format,
                        "action": p.action, "reason": p.reason,
                        "before": p.before,
                        "estimated_files_after": p.estimated_files_after,
                    }
                    for p in plans
                ], indent=2))
            else:
                for p in plans:
                    print(f"{p.partition} [{p.format}]  {p.action}: {p.reason} "
                          f"(est. files after: {p.estimated_files_after})")
        else:  # compact
            report = compact_dataset(
                args.root, args.target_bytes, args.min_files, dry_run=args.dry_run
            )
            if args.json:
                print(json.dumps(report, indent=2))
            else:
                _print_report(report)
    except (NotADirectoryError, ValueError, RuntimeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
