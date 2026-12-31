# LabFlow

**A laboratory batching simulator and validation workload for Mesa 4.0.**

How do batch size, dispatch rules, and analyzer availability affect sample turnaround? LabFlow compares policies on paired synthetic workloads and checks whether Mesa's scheduling, run control, data recording, and scenario APIs preserve the results. Laboratory batching makes event-order effects observable because one event can change which samples enter a batch.

[Quick start](#quick-start) · [Architecture](#how-it-works) · [Results](#example-results) · [Mesa compatibility](#mesa-compatibility) · [Research report](docs/mesa-research-report.md)

LabFlow is an independent educational project. It uses synthetic samples and simplified workflows for exploring operations trade-offs.

## Quick start

Use Python 3.12 or newer and run these commands from the repository root.

**macOS or Linux**

```bash
python3 -m venv .venv
source .venv/bin/activate
```

**Windows PowerShell**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Install the pinned dependencies and run the default experiment.

```bash
python -m pip install -r requirements.txt
python -m labflow.experiments --output-dir results
```

The experiment runs three policies across ten seeds and writes `results/scenario_runs.csv` with one row per run and `results/scenario_summary.json` with per-run results and policy summaries. Pass `--seeds 101 202` to try a smaller comparison.

The requirements file installs the bundled Mesa development wheel. Its version, provenance, and SHA-256 checksum are documented in [vendor/README.md](vendor/README.md).

### Run or resume a Mesa scenario sweep

Run the same policy comparison sequentially with Mesa's `InMemoryStore` or in a process pool with a `DiskStore`.

```bash
python -m labflow.experiments --runner mesa --output-dir results/mesa-sequential
python -m labflow.experiments --runner mesa --workers 2 --store-dir results/mesa-store --output-dir results/mesa-parallel
python -m labflow.experiments --runner mesa --resume --workers 2 --store-dir results/mesa-store --output-dir results/mesa-resumed
```

Start each new disk-backed sweep in a fresh store directory. Resume uses the policies and seeds saved in the original store. The CSV and JSON include the Mesa scenario and replication IDs. If any runs are incomplete, the CLI exits with status 1 after exporting successful runs and listing incomplete runs in the JSON. See the [validation report](docs/mesa-validation.md#phase-4--scenario-execution) for compatibility and recovery details.

### Compare five policies under variable demand and downtime

```bash
python -m labflow.dynamic_experiments --output-dir results/dynamic
```

Each seed defines a synthetic shift with peak arrivals, emergency samples, breakdowns, repairs, and maintenance. All five policies receive the same shift workload. The command exports per-run CSV, summary CSV, and JSON. See the [dynamic comparison report](docs/mesa-validation.md#phase-5--dynamic-laboratory) for assumptions, policy definitions, and measured results.

### Benchmark sequential and process-pool scenario sweeps

With `psutil` installed, run the benchmark from the repository root. It uses fresh DiskStores and records wall time, sampled process-tree memory, throughput, and export checks for each repetition.

```bash
python -m pip install psutil==7.2.2
python -m labflow.scenario_benchmark --output-dir results/benchmark
```

Pass `--mesa-source` with a local Mesa checkout to include a second build. See the [benchmark methodology and results](docs/mesa-validation.md#phase-7--scenario-benchmarks).

### Run one simulation in Python

```python
from labflow import LabFlowModel

model = LabFlowModel(rng=42, n_analyzers=3, batch_capacity=2, max_batching_delay=10.0)
model.run_horizon()
metrics = model.get_metrics()
print(f"Completed samples: {metrics['total_completed']}")
print(f"Mean turnaround: {metrics['mean_turnaround_time_min']:.2f} minutes")
```

## Interactive dashboard

Install the optional visualization dependencies in the same environment.

```bash
python -m pip install -r requirements-viz.txt
solara run labflow/app.py
```

Open the local URL printed by Solara. Adjust the analyzer count, batch capacity, or timeout, then select **Reset** to apply the settings. Use **Step** or **Play** to watch the queue, analyzer utilization, and turnaround times change.

![LabFlow dashboard at 60 simulated minutes, showing queue history, analyzer utilization, and turnaround times](docs/dashboard_running.png)

[Initial state](docs/dashboard_initial.png) · [Reset with three analyzers](docs/dashboard_reset_3analyzers.png)

## How it works

```mermaid
flowchart LR
    Arrival["Sample arrives"] --> Queue["Join FIFO queue"]
    Queue --> Batch["Analyzer runs batch"]
    Batch --> Done["Samples complete"]
```

In the baseline, samples wait in FIFO order. A free analyzer starts a batch when the queue reaches capacity or the oldest sample reaches its timeout. LabFlow cancels the pending timeout through Mesa's event handle when a full batch starts. Mesa's event queue advances the clock without polling. At exactly equal timestamps, completions run first, then arrivals, then timeouts.

The dynamic model shares sample and analyzer lifecycle logic with the baseline. It adds shift-specific demand, emergency samples, maintenance, and failures. During an outage a loaded batch stays in place and resumes its remaining work after repair. A dispatch check runs after all arrivals and availability changes at that timestamp.

The scenario runner assigns one policy ID and one replication ID to each run, passes the original workload seed to Mesa, and checks the resulting arrival timestamps across policies. The dynamic comparison generates one immutable arrival and outage workload per seed and gives it to every policy. This paired design helps distinguish policy effects from workload variation.

## Example results

Each policy starts with an empty queue and runs for eight simulated hours. Samples follow a Poisson arrival process averaging 12 per hour, and each batch takes 20 minutes to process. Each seed gives all three policies the same arrival timestamps.

| Policy | Analyzers | Batch size | Timeout | Mean wait | P95 turnaround | Utilization | Completed/hour |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Small batches | 2 | 2 | 10 min | 20.19 min | 62.32 min | 90.4% | 10.14 |
| Larger batches | 2 | 4 | 30 min | 8.11 min | 44.23 min | 46.7% | 10.62 |
| Extra analyzer | 3 | 2 | 10 min | 3.93 min | 32.12 min | 66.9% | 10.80 |

With two analyzers, increasing batch size and allowing a longer timeout cut mean wait from **20.19 to 8.11 minutes** in this experiment. Keeping small batches and adding a third analyzer brought mean wait down to **3.93 minutes**, with the lowest average batch fill rate of the three policies.

Each result is an average of ten per-run statistics. The P95 column averages the 95th percentile from each run. Wait times include samples that started processing by the horizon, and turnaround times include samples that finished. Samples still waiting or processing are counted separately in the exports. See the [checked-in example summary](examples/example_summary.json) for the full set of metrics.

### Dynamic shifts and execution benchmarks

Across 30 paired synthetic shifts, priority-aware dispatch had the lowest mean emergency wait (**6.50 min**). Fixed-size batching with a timeout had the lowest overall mean wait (**33.35 min**) and P95 turnaround (**85.50 min**). All 150 policy runs conserved samples. [Dynamic metrics and assumptions](docs/mesa-validation.md#phase-5--dynamic-laboratory)

The 48 benchmark trials covered 30, 100, 500, and 1,000 runs with three repetitions per build and execution mode. At 1,000 runs on pinned main, median wall time was **7.47 s sequential** and **7.61 s with four workers**, including DiskStore readback and export. Exports matched across modes, builds, and repetitions for each size. [Wall times, peak memory, and hardware](docs/mesa-validation.md#phase-7--scenario-benchmarks)

## Mesa compatibility

Validation used Python 3.12.10 on Windows with the bundled `mesa-4.0.0a4.dev0` wheel and pinned main `262a8940dc49e695727c1d45342cc8dfc6af64a9`. The bundled snapshot has a recorded wheel hash and no recorded source commit. Both builds report the same runtime version string, so check `mesa.__file__` when switching. The [validation guide](docs/mesa-validation.md#reproduce-on-windows-powershell) shows how to reproduce both environments.

- The recurring callback supports the wheel's model-only call and main's `(model, time)` call. Both builds still require one `_default_schedule` access to disable Mesa's default step for this event-only model. [Mesa PR #5292](https://github.com/mesa/mesa/pull/5292), [lifecycle discussion #4977](https://github.com/mesa/mesa/discussions/4977)
- Fractional timestamps that represent the same decimal time can compare differently. In the two-arrival reproduction, this starts a partial batch before an arrival can fill it. [Mesa #4145](https://github.com/mesa/mesa/issues/4145), [LabFlow reproduction and controls](docs/mesa-validation.md#phase-3--fractional-event-times)
- Scenario and recorder APIs are experimental. Use the same Mesa build when reopening a DiskStore. A recorder captures the automatic final row only when the stop time is on its recording grid. Holding a Mesa `Dataset` also retains its recorder and model. [Scenario validation](docs/mesa-validation.md#phase-4--scenario-execution), [recorder validation](docs/mesa-validation.md#phase-6--lifecycle-recorders-and-retention)

## Upstream contribution opportunities

The [research report](docs/mesa-research-report.md) records upstream ownership, separates observed behavior from open questions, and links to a Mesa-only reproduction and proposed regression test for the existing floating-point issue. The laboratory case supplies a concrete impact measure for the contributors already working on that issue. Recorder cleanup and a public way to disable the default step are separate design discussions. [Mesa contributor guidance](https://github.com/mesa/mesa/blob/main/CONTRIBUTING.md)

## Development

| File | Role |
| --- | --- |
| [`labflow/model.py`](labflow/model.py) | Scenario parameters, event scheduling, and metrics |
| [`labflow/agents.py`](labflow/agents.py) | Sample and analyzer agents |
| [`labflow/experiments.py`](labflow/experiments.py) | Matched-seed policy comparisons and exports |
| [`labflow/dynamic.py`](labflow/dynamic.py) | Seeded shift generation, outages, and dispatch policies |
| [`labflow/dynamic_experiments.py`](labflow/dynamic_experiments.py) | Paired dynamic policy comparison |
| [`labflow/scenario_benchmark.py`](labflow/scenario_benchmark.py) | Isolated DiskStore timing, memory sampling, and output checks |
| [`labflow/app.py`](labflow/app.py) | Solara dashboard |

```bash
python -m pytest -v
python -m ruff check labflow tests
python -m ruff format --check labflow tests
```

The dashboard smoke test runs when the optional visualization dependencies are installed.

### Docker

The [Dockerfile](Dockerfile) verifies the bundled Mesa wheel and runs the headless simulation as a non-root user.

```bash
docker build -t labflow:0.1.0 .
docker run --rm labflow:0.1.0 pytest -v
docker run --name labflow-results labflow:0.1.0
docker cp labflow-results:/tmp/labflow_results ./results-docker
docker rm labflow-results
```

## License

LabFlow is licensed under [Apache 2.0](LICENSE). See [third-party notices](THIRD_PARTY_NOTICES.md) for the bundled Mesa dependency.

The original LabFlow implementation used Gemini / Antigravity under the repository owner’s direction. Codex assisted with the Mesa validation work, including implementation, tests, measurement scripts, and documentation.
