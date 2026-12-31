#!/usr/bin/env python3
"""Deterministic Longest-Processing-Time-First (LPT) test sharder.

Reads newline-separated test names on stdin and writes the selected shard's test
names to stdout. Uses an optional JSON map of {test_name: estimated_seconds} to
balance shard runtimes, falling back cleanly to a uniform default weight for
unknown tests or when no weights file is present.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import sys


DEFAULT_WEIGHT = 1.0


def load_weights(weights_path: Path | None) -> dict[str, float]:
    """Load test duration weights from JSON; return {} if path is None or absent."""
    if weights_path is None or not weights_path.is_file():
        return {}
    raw = json.loads(weights_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"weights file must contain a JSON object: {weights_path}")
    out: dict[str, float] = {}
    for name, value in raw.items():
        if not isinstance(name, str) or not name.strip():
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"weight for {name!r} must be a positive number")
        w = float(value)
        if not math.isfinite(w) or w <= 0:
            raise ValueError(f"weight for {name!r} must be a finite positive number")
        out[name] = w
    return out


def partition_lpt(
    tests: list[str],
    parts: int,
    weights: dict[str, float] | None = None,
    default_weight: float = DEFAULT_WEIGHT,
) -> tuple[list[list[str]], list[float]]:
    """Partition tests into `parts` disjoint shards using deterministic LPT bin-packing.

    Ordering & tie-breaking:
    - Tests are deduplicated and sorted by (weight desc, name asc).
    - Each test is assigned to the shard with (total_weight asc, shard_index asc).
    """
    if parts < 1:
        raise ValueError(f"parts must be >= 1, got {parts}")
    if not math.isfinite(default_weight) or default_weight <= 0:
        raise ValueError(f"default_weight must be a finite positive number, got {default_weight}")

    weight_map = weights or {}
    unique_tests = sorted({t.strip() for t in tests if t and t.strip()})

    def weight_of(name: str) -> float:
        w = weight_map.get(name, default_weight)
        if not math.isfinite(w) or w <= 0:
            return default_weight
        return float(w)

    ordered = sorted(unique_tests, key=lambda n: (-weight_of(n), n))
    bins: list[list[str]] = [[] for _ in range(parts)]
    totals: list[float] = [0.0] * parts

    for name in ordered:
        idx = min(range(parts), key=lambda i: (totals[i], i))
        bins[idx].append(name)
        totals[idx] += weight_of(name)

    return bins, totals


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--part", type=int, required=True, help="1-indexed shard number")
    p.add_argument("--parts", type=int, required=True, help="Total number of shards")
    p.add_argument("--weights", type=Path, default=None, help="Optional JSON weights file")
    p.add_argument("--default-weight", type=float, default=DEFAULT_WEIGHT)
    p.add_argument(
        "--stats-file",
        type=Path,
        default=None,
        help="Optional path to write a one-line shard weight summary",
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.parts < 1 or args.part < 1 or args.part > args.parts:
        print(f"part {args.part} of {args.parts} does not exist", file=sys.stderr)
        return 2

    tests = [line.strip() for line in sys.stdin if line.strip()]
    weights = load_weights(args.weights)
    bins, totals = partition_lpt(
        tests,
        parts=args.parts,
        weights=weights,
        default_weight=args.default_weight,
    )
    selected = bins[args.part - 1]
    shard_weight = totals[args.part - 1]
    total_weight = sum(totals)
    weighted_hits = sum(1 for t in selected if t in weights)

    if args.stats_file is not None:
        stats_line = (
            f"est weight {shard_weight:.1f}s of {total_weight:.1f}s "
            f"(weighted={weighted_hits}, default={args.default_weight:.1f}s)"
        )
        args.stats_file.write_text(stats_line + "\n", encoding="utf-8")

    for name in selected:
        print(name)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
