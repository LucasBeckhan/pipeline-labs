#!/usr/bin/env python3
"""Back-of-the-envelope cluster sizing; a benchmark is still mandatory."""

from __future__ import annotations

import argparse
import math


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-tb", type=float, required=True, help="decimal TB: 1 TB = 10^12 bytes")
    parser.add_argument("--target-minutes", type=float, required=True)
    parser.add_argument(
        "--worker-throughput-mibps",
        "--worker-throughput-mbps",
        dest="worker_throughput_mibps",
        type=float,
        default=80,
        help="measured end-to-end MiB/s per worker, not disk marketing speed",
    )
    parser.add_argument("--safety-factor", type=float, default=1.5)
    parser.add_argument("--cores-per-worker", type=int, default=4)
    parser.add_argument("--partition-mib", type=int, default=256)
    args = parser.parse_args()

    values = (
        args.input_tb, args.target_minutes, args.worker_throughput_mibps,
        args.safety_factor, args.cores_per_worker, args.partition_mib,
    )
    if not all(math.isfinite(value) and value > 0 for value in values):
        raise SystemExit("volume, time, throughput, safety factor, cores, and partition size must be finite and positive")
    # Keep decimal TB separate from binary MiB; 10 TB is not 10 TiB.
    input_mib = args.input_tb * 1_000_000_000_000 / (1024 * 1024)
    seconds = args.target_minutes * 60
    workers = math.ceil(
        input_mib / (args.worker_throughput_mibps * seconds) * args.safety_factor
    )
    partitions = math.ceil(input_mib / args.partition_mib)
    print("estimated_workers={0}".format(workers))
    print("estimated_cores={0}".format(workers * args.cores_per_worker))
    print("starting_partitions={0}".format(partitions))
    print("warning=calibrate worker throughput with representative data, joins, and sinks")


if __name__ == "__main__":
    main()
