"""Benchmark LabFlow's DiskStore scenario runner in isolated Python processes."""

import argparse
import csv
import hashlib
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

MODULE = "labflow.scenario_benchmark"
SAMPLE_SECONDS = 0.025
FIRST_SEED = 10_001


def run_trial(directory: Path, runs: int, workers: int) -> None:
    import mesa

    from labflow.experiments import (
        default_policies,
        export_results,
        run_scenario_experiments,
    )

    seeds = tuple(range(FIRST_SEED, FIRST_SEED + runs // 2))
    start = time.perf_counter()
    result = run_scenario_experiments(
        default_policies()[:2], seeds, store_dir=directory / "store", workers=workers
    )
    collected = time.perf_counter()
    export_results(
        directory,
        result.runs,
        result.summary,
        seeds=seeds,
        common_arrivals_verified=result.common_arrivals_verified,
        incomplete_runs=result.incomplete_runs,
    )
    metadata = {
        "mesa_path": str(Path(mesa.__file__).resolve()),
        "mesa_version": mesa.__version__,
        "sweep_readback_seconds": collected - start,
        "export_seconds": time.perf_counter() - collected,
    }
    (directory / "worker.json").write_text(json.dumps(metadata), encoding="utf-8")


def measure_trial(
    directory: Path, runs: int, workers: int, mesa_source: Path | None
) -> dict:
    import psutil

    directory.mkdir(parents=True, exist_ok=False)
    env = os.environ.copy()
    if mesa_source is None:
        env.pop("PYTHONPATH", None)
    else:
        env["PYTHONPATH"] = str(mesa_source)
    command = [
        sys.executable,
        "-m",
        MODULE,
        "--trial",
        str(directory),
        str(runs),
        str(workers),
    ]
    peak_rss = 0
    peak_children = 0
    samples = 0
    with (directory / "trial.log").open("w", encoding="utf-8") as log:
        start = time.perf_counter()
        with subprocess.Popen(
            command, env=env, stdout=log, stderr=subprocess.STDOUT
        ) as child:
            process = psutil.Process(child.pid)
            while child.poll() is None:
                try:
                    family = [process, *process.children(recursive=True)]
                    rss = 0
                    for member in family:
                        try:
                            rss += member.memory_info().rss
                        except psutil.NoSuchProcess:
                            continue
                    peak_rss = max(peak_rss, rss)
                    peak_children = max(peak_children, len(family) - 1)
                    samples += 1
                except psutil.NoSuchProcess:
                    pass
                try:
                    child.wait(timeout=SAMPLE_SECONDS)
                except subprocess.TimeoutExpired:
                    continue
            elapsed = time.perf_counter() - start
        if child.returncode:
            raise RuntimeError(
                f"Trial failed with exit code {child.returncode}. See {log.name}"
            )

    metadata = json.loads((directory / "worker.json").read_text(encoding="utf-8"))
    imported = Path(metadata["mesa_path"])
    if mesa_source is not None and not imported.is_relative_to(mesa_source):
        raise RuntimeError(
            f"Expected Mesa source at {mesa_source}, imported {imported}"
        )
    return {
        **metadata,
        "wall_seconds": elapsed,
        "runs_per_second": runs / elapsed,
        "peak_tree_rss_bytes": peak_rss,
        "peak_child_count": peak_children,
        "rss_samples": samples,
    }


def verify_outputs(directory: Path, runs: int) -> dict:
    json_path = directory / "scenario_summary.json"
    csv_path = directory / "scenario_runs.csv"
    payload = json.loads(json_path.read_text(encoding="utf-8"))
    rows = payload["runs"]
    expected_ids = [
        (policy, replica) for policy in range(2) for replica in range(runs // 2)
    ]
    actual_ids = [(row["scenario_id"], row["replication_id"]) for row in rows]
    if (
        payload["expected_runs"] != runs
        or actual_ids != expected_ids
        or payload["incomplete_runs"]
        or not payload["common_arrivals_verified"]
        or any(not row["conservation_ok"] for row in rows)
        or any(row["seed"] != FIRST_SEED + row["replication_id"] for row in rows)
    ):
        raise RuntimeError(
            f"Incomplete, duplicated, unpaired or non-conserved output in {directory}"
        )
    with csv_path.open(encoding="utf-8", newline="") as stream:
        csv_rows = list(csv.DictReader(stream))
    if csv_rows != [
        {key: "" if value is None else str(value) for key, value in row.items()}
        for row in rows
    ]:
        raise RuntimeError(f"CSV and JSON rows differ in {directory}")
    return {
        "completed_runs": len(rows),
        "unique_run_ids": len(set(actual_ids)),
        "paired_arrivals_verified": True,
        "all_conserved": True,
        "csv_sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest(),
        "json_sha256": hashlib.sha256(json_path.read_bytes()).hexdigest(),
    }


def main() -> None:
    if len(sys.argv) == 5 and sys.argv[1] == "--trial":
        directory, runs, workers = sys.argv[2:]
        run_trial(Path(directory), int(runs), int(workers))
        return

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument(
        "--mesa-source", type=Path, help="Also test Mesa from this local checkout."
    )
    parser.add_argument("--sizes", type=int, nargs="+", default=[30, 100, 500, 1000])
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--repetitions", type=int, default=3)
    args = parser.parse_args()
    if args.workers < 2 or args.repetitions < 1:
        parser.error("Use at least two pool workers and one repetition")
    if len(args.sizes) != len(set(args.sizes)) or any(
        size < 2 or size % 2 for size in args.sizes
    ):
        parser.error("Sizes must be distinct positive even numbers")
    try:
        import psutil
    except ImportError:
        parser.error(
            "This benchmark requires psutil. Install it with python -m pip install psutil."
        )
    builds = {"bundled": None}
    if args.mesa_source:
        builds["upstream"] = args.mesa_source.resolve(strict=True)

    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=False)
    cpu_affinity = getattr(psutil.Process(), "cpu_affinity", None)
    environment = {
        "platform": platform.platform(),
        "processor": platform.processor(),
        "python": platform.python_version(),
        "psutil": psutil.__version__,
        "physical_cores": psutil.cpu_count(logical=False),
        "logical_cores": psutil.cpu_count(),
        "available_logical_cores": len(cpu_affinity()) if cpu_affinity else None,
        "system_memory_bytes": psutil.virtual_memory().total,
        "rss_wait_seconds": SAMPLE_SECONDS,
    }
    (output / "environment.json").write_text(
        json.dumps(environment, indent=2), encoding="utf-8"
    )
    signatures = {}
    with (output / "trials.jsonl").open("w", encoding="utf-8") as results:
        for size in args.sizes:
            for repetition in range(1, args.repetitions + 1):
                worker_counts = (
                    (1, args.workers) if repetition % 2 else (args.workers, 1)
                )
                for label, source in builds.items():
                    for workers in worker_counts:
                        directory = output / f"{size}-{label}-w{workers}-r{repetition}"
                        print(f"Running {directory.name}", flush=True)
                        measurement = measure_trial(directory, size, workers, source)
                        checks = verify_outputs(directory, size)
                        signature = (checks["csv_sha256"], checks["json_sha256"])
                        if signature != signatures.setdefault(size, signature):
                            raise RuntimeError(f"Exports differ for {directory.name}")
                        row = {
                            "build": label,
                            "runs": size,
                            "workers": workers,
                            "repetition": repetition,
                            **measurement,
                            **checks,
                        }
                        results.write(json.dumps(row) + "\n")
                        results.flush()
                        print(
                            f"  {row['wall_seconds']:.2f}s, {row['peak_tree_rss_bytes'] / 2**20:.1f} MiB",
                            flush=True,
                        )


if __name__ == "__main__":
    main()
