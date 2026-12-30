"""Scenario experiment runner comparing LabFlow batching policies.

Runs three explicit policies across multiple fixed random seeds using identical
exogenous arrival streams (common random numbers) and exports per-run and
aggregate results to CSV and JSON.
"""

from __future__ import annotations

import argparse
import csv
import json
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import numpy as np

from labflow.model import LabFlowModel, LabFlowScenario

DEFAULT_SEEDS: tuple[int, ...] = (101, 202, 303, 404, 505, 606, 707, 808, 909, 1010)


@dataclass(frozen=True)
class PolicyConfig:
    """Explicit configuration for one experimental policy."""

    policy_name: str
    description: str
    arrival_rate: float
    n_analyzers: int
    batch_capacity: int
    processing_duration: float
    max_batching_delay: float
    simulation_duration: float

    def to_scenario(self, rng: int) -> LabFlowScenario:
        """Instantiate a ``LabFlowScenario`` for a given seed."""
        return LabFlowScenario(
            rng=rng,
            policy_name=self.policy_name,
            arrival_rate=self.arrival_rate,
            n_analyzers=self.n_analyzers,
            batch_capacity=self.batch_capacity,
            processing_duration=self.processing_duration,
            max_batching_delay=self.max_batching_delay,
            simulation_duration=self.simulation_duration,
        )


def default_policies(
    *,
    arrival_rate: float = 0.20,
    processing_duration: float = 20.0,
    simulation_duration: float = 480.0,
) -> list[PolicyConfig]:
    """Return the three core policies compared by LabFlow.

    At ``arrival_rate=0.20`` samples/min (12 samples/hr, ~96 per 8-hour shift)
    and ``processing_duration=20.0`` min per batch (3 batches/hr/analyzer):

    - Policy A (Small-Batch): max 12 samples/hr (tight capacity, short timeout).
    - Policy B (Larger-Batch): max 24 samples/hr (higher capacity, longer timeout).
    - Policy C (Increased Capacity): max 18 samples/hr (small-batch policy + 1 analyzer).
    """
    return [
        PolicyConfig(
            policy_name="A_small_batch",
            description="2 analyzers, batch capacity 2, max batching delay 10 min",
            arrival_rate=arrival_rate,
            n_analyzers=2,
            batch_capacity=2,
            processing_duration=processing_duration,
            max_batching_delay=10.0,
            simulation_duration=simulation_duration,
        ),
        PolicyConfig(
            policy_name="B_larger_batch",
            description="2 analyzers, batch capacity 4, max batching delay 30 min",
            arrival_rate=arrival_rate,
            n_analyzers=2,
            batch_capacity=4,
            processing_duration=processing_duration,
            max_batching_delay=30.0,
            simulation_duration=simulation_duration,
        ),
        PolicyConfig(
            policy_name="C_increased_capacity",
            description="3 analyzers, batch capacity 2, max batching delay 10 min",
            arrival_rate=arrival_rate,
            n_analyzers=3,
            batch_capacity=2,
            processing_duration=processing_duration,
            max_batching_delay=10.0,
            simulation_duration=simulation_duration,
        ),
    ]


def _numeric_summary(values: list[float | int | None]) -> dict[str, float | int | None]:
    clean = [float(v) for v in values if v is not None]
    if not clean:
        return {"mean": None, "std": None, "min": None, "max": None, "n": 0}
    arr = np.asarray(clean, dtype=float)
    std = float(np.std(arr, ddof=1)) if len(arr) > 1 else 0.0
    return {
        "mean": float(np.mean(arr)),
        "std": std,
        "min": float(np.min(arr)),
        "max": float(np.max(arr)),
        "n": int(len(arr)),
    }


def run_experiments(
    policies: list[PolicyConfig] | None = None,
    seeds: tuple[int, ...] = DEFAULT_SEEDS,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool]:
    """Run all policies across fixed seeds and verify common arrival workloads.

    Returns:
        Tuple of ``(per_run_rows, summary_rows, common_arrivals_verified)``.
    """
    if policies is None:
        policies = default_policies()

    per_run_rows: list[dict[str, Any]] = []
    arrivals_by_seed: dict[int, list[tuple[float, ...]]] = {seed: [] for seed in seeds}

    for policy in policies:
        for seed in seeds:
            scenario = policy.to_scenario(rng=seed)
            model = LabFlowModel(scenario=scenario)
            model.run_horizon()
            metrics = model.get_metrics()

            row = {
                "seed": seed,
                "policy_name": policy.policy_name,
                "arrival_rate": policy.arrival_rate,
                "n_analyzers": policy.n_analyzers,
                "batch_capacity": policy.batch_capacity,
                "processing_duration": policy.processing_duration,
                "max_batching_delay": policy.max_batching_delay,
                "simulation_duration": policy.simulation_duration,
                **{k: v for k, v in metrics.items() if k != "policy_name"},
            }
            per_run_rows.append(row)
            arrivals_by_seed[seed].append(
                tuple(s.arrival_time for s in model.all_samples)
            )

    common_arrivals_verified = all(
        len(set(streams)) == 1 for streams in arrivals_by_seed.values()
    )

    metric_keys = [
        "total_arrivals",
        "total_completed",
        "waiting_count",
        "processing_count",
        "mean_wait_time_min",
        "median_wait_time_min",
        "mean_turnaround_time_min",
        "p95_turnaround_time_min",
        "analyzer_utilization",
        "batch_fill_rate",
        "max_queue_length",
        "throughput_per_hour",
        "batches_started",
        "full_batches_started",
        "timeout_batches_started",
    ]

    summary_rows: list[dict[str, Any]] = []
    for policy in policies:
        policy_runs = [
            r for r in per_run_rows if r["policy_name"] == policy.policy_name
        ]
        summary: dict[str, Any] = {
            "policy_name": policy.policy_name,
            "description": policy.description,
            "n_seeds": len(policy_runs),
            "all_conserved": all(r["conservation_ok"] for r in policy_runs),
            "config": asdict(policy),
            "metrics": {},
        }
        for key in metric_keys:
            summary["metrics"][key] = _numeric_summary([r[key] for r in policy_runs])
        summary_rows.append(summary)

    return per_run_rows, summary_rows, common_arrivals_verified


def export_results(
    output_dir: str | Path,
    per_run_rows: list[dict[str, Any]],
    summary_rows: list[dict[str, Any]],
    *,
    common_arrivals_verified: bool,
    seeds: tuple[int, ...],
) -> tuple[Path, Path]:
    """Write per-run CSV and structured JSON summary to ``output_dir``."""
    out_path = Path(output_dir)
    out_path.mkdir(parents=True, exist_ok=True)

    csv_path = out_path / "scenario_runs.csv"
    if per_run_rows:
        fieldnames = list(per_run_rows[0].keys())
        with csv_path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(per_run_rows)

    json_path = out_path / "scenario_summary.json"
    payload = {
        "seeds": list(seeds),
        "common_arrivals_verified": common_arrivals_verified,
        "aggregation_note": (
            "Summary metrics report the mean, sample std, min, and max of "
            "per-run values across seeds (e.g., mean of per-run P95 "
            "turnaround times, not a pooled percentile across all samples). "
            "Finite-horizon runs right-censor samples still waiting "
            "(excluded from wait stats) or still waiting/processing (excluded "
            "from turnaround stats)."
        ),
        "summary": summary_rows,
        "runs": per_run_rows,
    }
    with json_path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)

    return csv_path, json_path


def _format_summary_table(summary_rows: list[dict[str, Any]]) -> str:
    header = (
        f"{'Policy':<22} {'Arr':>6} {'Done':>6} {'Wait':>6} {'Proc':>6} "
        f"{'MeanW':>7} {'MedW':>7} {'MeanT':>7} {'P95T':>7} "
        f"{'Util':>6} {'Fill':>6} {'MaxQ':>6} {'Done/h':>7}"
    )
    lines = [header, "-" * len(header)]
    for row in summary_rows:
        m = row["metrics"]

        def fmt(key: str, decimals: int = 2, metrics: dict[str, Any] = m) -> str:
            val = metrics[key]["mean"]
            return "n/a" if val is None else f"{val:.{decimals}f}"

        lines.append(
            f"{row['policy_name']:<22} "
            f"{fmt('total_arrivals', 1):>6} "
            f"{fmt('total_completed', 1):>6} "
            f"{fmt('waiting_count', 1):>6} "
            f"{fmt('processing_count', 1):>6} "
            f"{fmt('mean_wait_time_min', 2):>7} "
            f"{fmt('median_wait_time_min', 2):>7} "
            f"{fmt('mean_turnaround_time_min', 2):>7} "
            f"{fmt('p95_turnaround_time_min', 2):>7} "
            f"{fmt('analyzer_utilization', 3):>6} "
            f"{fmt('batch_fill_rate', 3):>6} "
            f"{fmt('max_queue_length', 1):>6} "
            f"{fmt('throughput_per_hour', 2):>7}"
        )
    return "\n".join(lines)


def main() -> None:
    """CLI entry point for running LabFlow scenario experiments."""
    parser = argparse.ArgumentParser(description="Run LabFlow policy comparisons.")
    parser.add_argument(
        "--output-dir",
        default="results",
        help="Directory to write scenario_runs.csv and scenario_summary.json.",
    )
    parser.add_argument(
        "--seeds",
        type=int,
        nargs="+",
        default=list(DEFAULT_SEEDS),
        help="List of fixed integer seeds.",
    )
    args = parser.parse_args()

    seeds = tuple(args.seeds)
    per_run, summary, common_ok = run_experiments(seeds=seeds)
    csv_path, json_path = export_results(
        args.output_dir,
        per_run,
        summary,
        common_arrivals_verified=common_ok,
        seeds=seeds,
    )

    print(f"Executed {len(per_run)} runs across {len(seeds)} seeds.")
    print(f"Common arrival streams verified: {common_ok}")
    print(
        "Note: Summary columns show means of per-run metrics across seeds "
        "(e.g., P95T is the mean of per-run P95 turnaround times, not pooled). "
        "Turnaround stats include completed samples only; wait stats include started samples."
    )
    print()
    print(_format_summary_table(summary))
    print()
    print(f"Exported CSV : {csv_path}")
    print(f"Exported JSON: {json_path}")


if __name__ == "__main__":
    main()
