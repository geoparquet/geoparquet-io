#!/usr/bin/env python3
"""Compare the base and head timings that scripts/run_matrix.sh wrote, as a Markdown table.

Exits 1 when a command got slower than the threshold.
"""

import argparse
import json
import sys
from pathlib import Path

BYTES_PER_MIB = 1024 * 1024


def _summarize(rows):
    """Least wall time and highest peak memory of one command's repeats on one revision."""
    if not rows or any(row["diagnostic"] for row in rows):
        raise ValueError("Expected nonempty, uninstrumented measurements")
    return {
        "input": f"{rows[0]['workload']}/{rows[0]['size']}",
        "seconds": min(row["wall_seconds"] for row in rows),
        "slowest": max(row["wall_seconds"] for row in rows),
        "runs": len(rows),
        "mib": max(row["peak_rss_bytes"] for row in rows) / BYTES_PER_MIB,
        "hashes": {json.dumps(row["output_sha256"], sort_keys=True) for row in rows},
        "environment": ", ".join(f"{k} {v}" for k, v in rows[0]["environment"].items()),
    }


def compare(results, commands, threshold):
    """Return the report's lines and the commands that are ``threshold`` percent slower."""
    lines, slower, environments = [], [], {}
    for command in commands:
        base, head = (
            _summarize(json.loads((Path(results) / side / f"{command}.json").read_text()))
            for side in ("base", "head")
        )
        environments = {"Base": base["environment"], "Head": head["environment"]}
        change = (head["seconds"] / base["seconds"] - 1) * 100
        if change >= threshold:
            slower.append(command)
        # A command whose own runs differ says nothing about the revision.
        stable = len(base["hashes"]) == len(head["hashes"]) == 1
        output = (
            "varies" if not stable else "same" if base["hashes"] == head["hashes"] else "changed"
        )
        lines.append(
            f"| {command} | {head['input']} | {base['seconds']:.3f} to {base['slowest']:.3f} "
            f"| {head['seconds']:.3f} to {head['slowest']:.3f} "
            f"| {change:+.1f}%{' slower than the limit' if change >= threshold else ''} "
            f"| {base['mib']:.0f} | {head['mib']:.0f} | {output} |"
        )
    return [
        "## Benchmark: base against head",
        "",
        f"Least to most of {head['runs']} interleaved runs; Change compares the least, and the limit",
        f"is {threshold:g}% slower. With 3 runs, a real 25% slowdown was missed in 16 to 33% of trials:",
        "use 10 near the limit. Changed output means the revisions did not write the same bytes, so",
        "their times may not be comparable.",
        "",
        *(f"- {side}: {environment}" for side, environment in environments.items()),
        "",
        "| Command | Input | Base s | Head s | Change | Base MiB | Head MiB | Output |",
        "|---|---|---:|---:|---:|---:|---:|---|",
        *lines,
    ], slower


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", help="Output directory of scripts/run_matrix.sh")
    parser.add_argument("commands", nargs="+")
    parser.add_argument("--threshold", type=float, default=20, help="percent (default: 20)")
    args = parser.parse_args()
    lines, slower = compare(args.results, args.commands, args.threshold)
    print("\n".join(lines))
    if slower:
        sys.exit(f"At least {args.threshold:g}% slower: {', '.join(slower)}")


if __name__ == "__main__":
    main()
