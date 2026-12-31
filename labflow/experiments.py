"""Scenario experiment runner comparing LabFlow batching policies.

Runs three explicit policies across multiple fixed random seeds using identical
exogenous arrival streams (common random numbers) and exports per-run and
aggregate results to CSV and JSON.
"""

from __future__ import annotations

import argparse
import csv
import json
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
from mesa.experimental.scenarios import (
    DiskStore,
    InMemoryStore,
    RunConfiguration,
    RunId,
    Store,
    resume_scenarios,
    run_scenarios,
)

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


class ExperimentScenario(LabFlowScenario):
    """A seeded policy replication with metadata saved in the store manifest."""

    workload_seed: int
    description: str


class LabFlowRunConfiguration(RunConfiguration):
    """Run each policy to its own horizon and persist its metrics and arrivals."""

    def __init__(self) -> None:
        super().__init__(LabFlowModel, until=1, outcomes="labflow")

    def run_model(self, model: LabFlowModel) -> None:
        model.run_horizon()
        model.stop()

    def extract_output(self, model: LabFlowModel) -> dict[str, Any]:
        columns = {
            name: pa.array([value], type=pa.float64() if value is None else None)
            for name, value in model.get_metrics().items()
            if name != "policy_name"
        }
        columns["arrival_stream"] = pa.array(
            [[sample.arrival_time for sample in model.all_samples]],
            type=pa.list_(pa.float64()),
        )
        table = pa.table(columns)
        # The bundled runner accepts DataFrames. Main stores Arrow tables directly.
        return {
            "labflow": table
            if hasattr(InMemoryStore, "to_arrow")
            else table.to_pandas()
        }


@dataclass
class ScenarioExperimentResult:
    runs: list[dict[str, Any]]
    summary: list[dict[str, Any]]
    common_arrivals_verified: bool
    seeds: tuple[int, ...]
    incomplete_runs: list[dict[str, Any]]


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

            per_run_rows.append(_run_row(policy, seed, metrics))
            arrivals_by_seed[seed].append(
                tuple(s.arrival_time for s in model.all_samples)
            )

    common_arrivals_verified = all(
        len(set(streams)) == 1 for streams in arrivals_by_seed.values()
    )

    return per_run_rows, _summarize(policies, per_run_rows), common_arrivals_verified


def _run_row(
    policy: PolicyConfig, seed: int, metrics: dict[str, Any]
) -> dict[str, Any]:
    config = asdict(policy)
    del config["description"]
    return {"seed": seed, **config, **metrics}


def _summarize(
    policies: list[PolicyConfig], per_run_rows: list[dict[str, Any]]
) -> list[dict[str, Any]]:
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

    return summary_rows


def run_scenario_experiments(
    policies: list[PolicyConfig] | None = None,
    seeds: tuple[int, ...] | None = None,
    *,
    store_dir: str | Path | None = None,
    workers: int = 1,
    resume: bool = False,
) -> ScenarioExperimentResult:
    """Execute a fresh sweep or resume a saved Mesa DiskStore experiment."""
    if workers < 1:
        raise ValueError("workers must be positive")
    if workers > 1 and store_dir is None:
        raise ValueError("Process-pool execution requires a DiskStore directory")
    if resume and (store_dir is None or policies is not None or seeds is not None):
        raise ValueError(
            "Resume requires a DiskStore and uses its saved policies and seeds"
        )

    if resume:
        store_context = DiskStore.from_directory(store_dir, ExperimentScenario)
    else:
        policies = default_policies() if policies is None else policies
        seeds = DEFAULT_SEEDS if seeds is None else seeds
        if not policies or len({p.policy_name for p in policies}) != len(policies):
            raise ValueError("Provide at least one policy with unique policy names")
        if not seeds or len(set(seeds)) != len(seeds):
            raise ValueError("Provide at least one seed with unique seed values")
        scenarios = [
            ExperimentScenario(
                rng=seed,
                workload_seed=seed,
                scenario_id=scenario_id,
                replication_id=replication_id,
                **asdict(policy),
            )
            for scenario_id, policy in enumerate(policies)
            for replication_id, seed in enumerate(seeds)
        ]
        store_context = (
            DiskStore(store_dir)
            if store_dir is not None
            else nullcontext(InMemoryStore())
        )

    config = LabFlowRunConfiguration()
    with store_context as store:
        with (
            ProcessPoolExecutor(max_workers=workers) if workers > 1 else nullcontext()
        ) as pool:
            if resume:
                resume_scenarios(config, store, executor=pool, progress=False)
            else:
                run_scenarios(
                    scenarios, config, store=store, executor=pool, progress=False
                )
        return _scenario_results(store)


def _scenario_results(store: Store) -> ScenarioExperimentResult:
    scenarios = sorted(
        store.read_scenarios(), key=lambda s: (s.scenario_id, s.replication_id)
    )
    succeeded = store.succeeded()
    outcomes = []
    if succeeded:
        if hasattr(store, "to_arrow"):
            outcomes = store.to_arrow("labflow", parameters=[]).to_pylist()
        else:
            # The bundled Store only exposes per-run retrieval.
            for run_id in succeeded:
                table = pa.Table.from_pandas(store.retrieve_output(run_id)["labflow"])
                outcomes.extend({**row, **asdict(run_id)} for row in table.to_pylist())
    by_id = {
        RunId(row.pop("scenario_id"), row.pop("replication_id")): row
        for row in outcomes
    }
    if len(by_id) != len(outcomes) or by_id.keys() != succeeded.keys():
        raise RuntimeError(
            "Mesa store must return exactly one outcome per successful run"
        )

    policies = {}
    seeds = {}
    runs = []
    incomplete = []
    arrivals_by_seed = {}
    unsucceeded = store.failed() | store.aborted() | store.pending()
    for scenario in scenarios:
        run_id = RunId(scenario.scenario_id, scenario.replication_id)
        if run_id.scenario_id not in policies:
            policies[run_id.scenario_id] = PolicyConfig(
                **{f.name: getattr(scenario, f.name) for f in fields(PolicyConfig)}
            )
        policy = policies[run_id.scenario_id]
        seeds[run_id.replication_id] = scenario.workload_seed
        identifiers = asdict(run_id)
        if run_id in by_id:
            metrics = by_id[run_id]
            stream = metrics.pop("arrival_stream")
            arrivals_by_seed.setdefault(scenario.workload_seed, set()).add(
                tuple(stream)
            )
            runs.append(
                {**_run_row(policy, scenario.workload_seed, metrics), **identifiers}
            )
        else:
            record = unsucceeded[run_id]
            failure = record.failure
            incomplete.append(
                {
                    **identifiers,
                    "seed": scenario.workload_seed,
                    "policy_name": policy.policy_name,
                    "status": record.status.value,
                    "failure": (
                        {**asdict(failure), "origin": failure.origin.value}
                        if failure
                        else None
                    ),
                }
            )

    return ScenarioExperimentResult(
        runs,
        _summarize(list(policies.values()), runs),
        not incomplete
        and all(len(streams) == 1 for streams in arrivals_by_seed.values()),
        tuple(seeds.values()),
        incomplete,
    )


def export_results(
    output_dir: str | Path,
    per_run_rows: list[dict[str, Any]],
    summary_rows: list[dict[str, Any]],
    *,
    common_arrivals_verified: bool,
    seeds: tuple[int, ...],
    incomplete_runs: list[dict[str, Any]] | None = None,
) -> tuple[Path, Path]:
    """Write per-run CSV and structured JSON summary to ``output_dir``."""
    out_path = Path(output_dir)
    out_path.mkdir(parents=True, exist_ok=True)

    csv_path = out_path / "scenario_runs.csv"
    if per_run_rows or incomplete_runs is not None:
        fieldnames = (
            list(per_run_rows[0])
            if per_run_rows
            else ["seed", "policy_name", "scenario_id", "replication_id"]
        )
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
    if incomplete_runs is not None:
        payload["expected_runs"] = len(per_run_rows) + len(incomplete_runs)
        payload["incomplete_runs"] = incomplete_runs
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
        help="List of fixed integer seeds.",
    )
    parser.add_argument(
        "--runner",
        choices=("manual", "mesa"),
        default="manual",
        help="Use the original loop or Mesa's experimental Scenario runner.",
    )
    parser.add_argument("--store-dir", type=Path, help="Mesa DiskStore directory.")
    parser.add_argument(
        "--workers",
        type=int,
        default=1,
        help="Use a process pool with a DiskStore when greater than one.",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Resume the saved Mesa sweep from --store-dir.",
    )
    args = parser.parse_args()

    seeds = None if args.seeds is None else tuple(args.seeds)
    incomplete = None
    if args.runner == "mesa":
        try:
            result = run_scenario_experiments(
                seeds=seeds,
                store_dir=args.store_dir,
                workers=args.workers,
                resume=args.resume,
            )
        except ValueError as exc:
            parser.error(str(exc))
        per_run, summary, common_ok = (
            result.runs,
            result.summary,
            result.common_arrivals_verified,
        )
        seeds = result.seeds
        incomplete = result.incomplete_runs
    else:
        if args.store_dir is not None or args.workers != 1 or args.resume:
            parser.error("--store-dir, --workers and --resume require --runner mesa")
        seeds = DEFAULT_SEEDS if seeds is None else seeds
        per_run, summary, common_ok = run_experiments(seeds=seeds)
    csv_path, json_path = export_results(
        args.output_dir,
        per_run,
        summary,
        common_arrivals_verified=common_ok,
        seeds=seeds,
        incomplete_runs=incomplete,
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
    if incomplete:
        print(
            f"{len(incomplete)} runs are incomplete. See incomplete_runs in the JSON export."
        )
        raise SystemExit(1)


if __name__ == "__main__":
    main()
