"""Generate a small partitioned dataset full of tiny files, for the demo.

Usage: python examples/make_sample_data.py [output_dir]   (default: sample_data)

Creates Hive-style partitions, each holding many small CSV files -- the shape
a dataset takes after frequent incremental appends.
"""

import csv
import random
import sys
from pathlib import Path

random.seed(42)

root = Path(sys.argv[1] if len(sys.argv) > 1 else "sample_data")
header = ["order_id", "customer_id", "amount", "status"]

order_id = 0
for date in ("2026-12-18", "2026-12-19", "2026-12-20"):
    for region in ("us-west", "us-east"):
        partition = root / f"date={date}" / f"region={region}"
        partition.mkdir(parents=True, exist_ok=True)
        # 12 tiny appends per partition, 25 rows each.
        for part in range(12):
            with (partition / f"part-{part:05d}.csv").open(
                "w", newline="", encoding="utf-8"
            ) as fh:
                writer = csv.writer(fh)
                writer.writerow(header)
                for _ in range(25):
                    order_id += 1
                    writer.writerow([
                        order_id,
                        random.randint(1000, 9999),
                        f"{random.uniform(5, 500):.2f}",
                        random.choice(["paid", "paid", "paid", "refunded", "pending"]),
                    ])

print(f"Wrote {order_id} rows across 6 partitions under {root}/")
