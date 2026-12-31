"""Run and export the paired five-policy dynamic laboratory comparison."""

import argparse
import csv
import json
from pathlib import Path
from statistics import fmean
from typing import Any

from labflow.dynamic import DispatchPolicy, DynamicLabModel, generate_workload

DEFAULT_SEEDS = tuple(range(101, 131))
REPORTED_METRICS = (
    "mean_wait_time_min",
    "median_wait_time_min",
    "p95_turnaround_time_min",
    "throughput_per_hour",
    "analyzer_utilization",
    "batch_fill_rate",
    "max_queue_length",
    "mean_emergency_wait_time_min",
    "unfinished_samples",
    "total_arrivals",
    "total_completed",
    "emergency_arrivals",
    "emergency_started",
)


def run_comparison(seeds: tuple[int, ...] = DEFAULT_SEEDS) -> dict[str, Any]:
    """Run every policy on the same demand and outage calendar for each seed."""
    if not seeds or len(seeds) != len(set(seeds)):
        raise ValueError("Provide a nonempty sequence of distinct workload seeds")

    runs = []
    for seed in seeds:
        workload = generate_workload(seed)
        expected = [(arrival.time, arrival.emergency) for arrival in workload.arrivals]
        for policy in DispatchPolicy:
            model = DynamicLabModel(workload, policy)
            model.run_horizon()
            actual = [
                (sample.arrival_time, sample.unique_id in model.emergency_ids)
                for sample in model.all_samples
            ]
            if actual != expected:
                raise RuntimeError(f"Unpaired demand for seed {seed}, policy {policy}")
            metrics = model.get_metrics()
            if not metrics["conservation_ok"]:
                raise RuntimeError(
                    f"Sample conservation failed for seed {seed}, policy {policy}"
                )
            runs.append({"seed": seed, **metrics})

    summary = []
    for policy in DispatchPolicy:
        rows = [row for row in runs if row["policy_name"] == policy.value]
        means = {}
        for key in REPORTED_METRICS:
            defined = [row[key] for row in rows if row[key] is not None]
            means[key] = fmean(defined) if defined else None
        summary.append(
            {
                "policy_name": policy.value,
                "runs": len(rows),
                **means,
                "conserved_runs": sum(row["conservation_ok"] for row in rows),
            }
        )

    return {
        "seeds": list(seeds),
        "paired_arrivals_and_priorities_verified": True,
        "shared_outage_calendar_per_seed": True,
        "aggregation": "Unweighted mean of defined per-shift metrics across workload seeds.",
        "summary": summary,
        "runs": runs,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seeds", nargs="+", type=int, default=DEFAULT_SEEDS)
    parser.add_argument("--output-dir", type=Path, default=Path("results/dynamic"))
    args = parser.parse_args()
    results = run_comparison(tuple(args.seeds))
    args.output_dir.mkdir(parents=True, exist_ok=True)
    for filename, rows in (
        ("dynamic_runs.csv", results["runs"]),
        ("dynamic_summary.csv", results["summary"]),
    ):
        with (args.output_dir / filename).open(
            "w", encoding="utf-8", newline=""
        ) as output:
            writer = csv.DictWriter(output, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    (args.output_dir / "dynamic_results.json").write_text(
        json.dumps(results, indent=2, allow_nan=False), encoding="utf-8"
    )
    print(f"Exported {len(results['runs'])} conserved paired runs to {args.output_dir}")


if __name__ == "__main__":
    main()
