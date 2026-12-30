# LabFlow

**An agent-based simulator for laboratory sample batching.**

How do batch size, batching timeouts, and the number of analyzers affect sample turnaround? LabFlow uses Mesa’s continuous-time event scheduler to compare those choices under the same simulated arrivals. Run a policy comparison from the command line or explore the queue in an interactive dashboard.

[Quick start](#quick-start) · [Interactive dashboard](#interactive-dashboard) · [How it works](#how-it-works) · [Example results](#example-results)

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

Samples wait in arrival order. A free analyzer starts a batch when the queue has enough samples to fill it or when the oldest sample reaches the timeout. If all analyzers are busy, the queue waits until one becomes free.

Mesa advances the simulation through scheduled events in continuous time. When events share a timestamp, completions run first, then arrivals, then timeouts.

## Example results

Each policy starts with an empty queue and runs for eight simulated hours. Samples follow a Poisson arrival process averaging 12 per hour, and each batch takes 20 minutes to process. Each seed gives all three policies the same arrival timestamps.

| Policy | Analyzers | Batch size | Timeout | Mean wait | P95 turnaround | Utilization | Completed/hour |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Small batches | 2 | 2 | 10 min | 20.19 min | 62.32 min | 90.4% | 10.14 |
| Larger batches | 2 | 4 | 30 min | 8.11 min | 44.23 min | 46.7% | 10.62 |
| Extra analyzer | 3 | 2 | 10 min | 3.93 min | 32.12 min | 66.9% | 10.80 |

With two analyzers, increasing batch size and allowing a longer timeout cut mean wait from **20.19 to 8.11 minutes** in this experiment. Keeping small batches and adding a third analyzer brought mean wait down to **3.93 minutes**, with the lowest average batch fill rate of the three policies.

Each result is an average of ten per-run statistics. The P95 column averages the 95th percentile from each run. Wait times include samples that started processing by the horizon, and turnaround times include samples that finished. Samples still waiting or processing are counted separately in the exports. See the [checked-in example summary](examples/example_summary.json) for the full set of metrics.

## Development

| File | Role |
| --- | --- |
| [`labflow/model.py`](labflow/model.py) | Scenario parameters, event scheduling, and metrics |
| [`labflow/agents.py`](labflow/agents.py) | Sample and analyzer agents |
| [`labflow/experiments.py`](labflow/experiments.py) | Matched-seed policy comparisons and exports |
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

LabFlow was developed with AI coding assistance from Gemini / Antigravity under the repository owner’s direction.
