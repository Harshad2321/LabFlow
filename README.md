# LabFlow — Agent-Based Laboratory Resource Allocation Simulator

LabFlow is a **standalone educational project** demonstrating Mesa `4.0.0a4.dev`'s continuous-time event scheduling APIs through a synthetic laboratory sample batching simulation.

> **Disclaimer:** LabFlow uses synthetic data and illustrative assumptions only. It is **not** a clinical decision-making system, contains no patient records, and is **not** an official Mesa contribution or pull request.

## Problem and Motivation

Laboratory analyzers often process samples in batches rather than one at a time. Operators face a classic operations-research trade-off:

- **Small batches / short timeouts** reduce batch-accumulation delay, but consume analyzer cycles faster and can saturate capacity under load.
- **Large batches / longer timeouts** improve analyzer utilization per sample and increase effective throughput capacity, but delay waiting samples until a full batch forms or a timeout expires.
- **Additional analyzers** relieve congestion without raising batching delay, but increase idle equipment and can reduce batch fill rate when arrivals are sparse.

LabFlow models this trade-off in pure continuous time using scheduled events rather than fixed ticks or polling loops.

## How LabFlow Differs from Existing Mesa Examples

- **Compared to `examples/mmc_queue/`:** `mmc_queue` models single-customer service (`capacity = 1`) with exponentially distributed service durations and validates against Erlang C steady-state formulas. LabFlow models **batch processing (`capacity >= 1`)**, fixed batch processing durations, and a **maximum batching delay timeout** with explicit stale-timeout cancellation and simultaneous-event tie-breaking.
- **Compared to emergency-room / triage models:** Clinical workflow models typically involve heterogeneous triage priorities, multi-stage pathways, and clinician agents. LabFlow intentionally omits clinical detail and triage logic, focusing strictly on a single FIFO batching stage and quantitative capacity trade-offs.

## Project Structure

```text
LabFlow/
  labflow/
    __init__.py               # Public package exports
    agents.py                 # Sample and Analyzer Mesa Agent classes + state enums
    model.py                  # LabFlowScenario, LabFlowModel, EventPriority, metrics
    experiments.py            # Multi-seed CRN policy comparison + CSV/JSON export CLI
    app.py                    # Optional read-only Solara visualization app
  tests/
    test_labflow.py           # Deterministic, hand-calculated, and edge-case tests
    test_experiments.py       # Common-arrival and CSV/JSON export tests
    test_app.py               # Optional Solara render smoke test
  vendor/
    mesa-4.0.0a4.dev0-py3-none-any.whl  # Verified Mesa 4.0.0a4.dev snapshot wheel
    MESA_LICENSE              # Upstream Mesa Apache 2.0 license
    MESA_NOTICE               # Upstream Mesa copyright notice
    README.md                 # Wheel provenance & SHA-256 checksum
  examples/
    example_summary.json      # Compact reproducible sample of experiment results
  docs/
    dashboard_initial.png     # Live Solara screenshot at t = 0.0 min
    dashboard_running.png     # Live Solara screenshot at t = 60.0 min (seed = 42)
    dashboard_reset_3analyzers.png  # Live Solara screenshot after changing Analyzers to 3 & Reset
  pyproject.toml              # Package metadata, pytest & ruff configuration
  requirements.txt            # Exact pinned core + headless dev dependencies
  requirements-viz.txt        # Exact pinned optional Solara visualization dependencies
  Dockerfile                  # Reproducible non-root Python 3.12 container image
  LICENSE                     # Apache License 2.0
  THIRD_PARTY_NOTICES.md      # Preserved upstream dependency notices
  README.md
```

## Architecture and Event Scheduling

### Agent Lifecycles

- **`Sample` (`mesa.Agent`):**
  - Created on arrival in state `WAITING` (`arrival_time`).
  - Transitions once to `PROCESSING` (`start_time`, `analyzer_id`, `batch_id`). A second transition raises `RuntimeError`, structurally preventing duplicate processing.
  - Transitions once to `COMPLETED` (`completion_time`).
  - Samples remain retained after completion so conservation (`arrivals == waiting + processing + completed`) and lifecycle timestamps stay auditable.
- **`Analyzer` (`mesa.Agent`):**
  - Initialized in state `IDLE` (`A1`, `A2`, ...).
  - Transitions to `BUSY` when dispatched `1..batch_capacity` FIFO samples and schedules completion via `model.schedule_event(..., after=processing_duration)`.
  - On completion, marks all samples in its batch `COMPLETED`, accumulates `completed_busy_time`, returns to `IDLE`, and triggers follow-on dispatch.

### Pure Event-Driven Execution & Simultaneous Event Tie-Breaking

LabFlow cancels Mesa's default periodic step schedule (`self._default_schedule.cancel()`). Every state transition occurs exclusively via scheduled events:

| Event | Mesa Priority | Rationale |
|---|---|---|
| Batch completion | `Priority.HIGH` (`1`) | Frees the analyzer before arrivals or timeouts at the same timestamp are evaluated. |
| Sample arrival | `Priority.DEFAULT` (`5`) | Enqueues arriving samples (allowing them to complete a full batch and cancel a pending timeout) before partial-batch timeouts fire. |
| Batch timeout | `Priority.LOW` (`10`) | Fires a partial batch only after completions and arrivals at the same timestamp have settled. |

Additional simultaneous ties (for example, two analyzers finishing at the exact same minute) are broken deterministically by Mesa's heap ordering `(time, priority, unique_id)`.

### Stale Timeout Cancellation

Only one timeout event tracks the oldest waiting sample at any instant. Whenever the queue empties, a full batch dispatches, all analyzers become busy, or the queue head changes, LabFlow:

1. Cancels the pending Mesa `Event` natively (`event.cancel()`), and
2. Increments a monotonic generation token verified at the start of `_handle_batch_timeout`.

## Simulation Methodology

- All timestamps and durations use **simulation minutes** consistently.
- Default working horizon: **480.0 minutes (8 hours)** starting from an empty system.
- Default arrival process: homogeneous Poisson process (`arrival_rate = 0.20` samples/min, ~12 samples/hour).
- Processing duration is deterministic per batch (`20.0` minutes by default), regardless of batch size.
- **Common Random Numbers (CRN):** `model.rng` is used exclusively for exogenous inter-arrival draws. Identical seeds therefore produce identical arrival timestamp streams across all policies, verified automatically by `common_arrivals_verified` in `labflow/experiments.py` and `tests/test_experiments.py`.

### Sample States and Finite-Horizon Censoring

At the simulation horizon (`t = 480.0` min), every arrived sample belongs to exactly one of three states:

1. **`COMPLETED`:** Finished processing (`completion_time <= horizon`). Included in `total_completed`, `throughput_per_hour`, waiting-time stats, and turnaround-time stats.
2. **`PROCESSING`:** Currently inside an analyzer (`start_time <= horizon`, no `completion_time`). Included in `processing_count`, **analyzer utilization** (via elapsed time `horizon - batch_start_time`), and waiting-time stats (`start_time` is known). **Right-censored** for turnaround time (excluded from turnaround stats).
3. **`WAITING`:** Still in the FIFO queue (`arrival_time <= horizon`, no `start_time` or `completion_time`). Included in `waiting_count`. **Right-censored** for both waiting-time and turnaround-time stats.

Because right-censored samples tend to be the ones arriving late or experiencing the longest congestion delays, naive finite-horizon waiting and turnaround metrics **understate** true long-run congestion on heavily loaded policies (such as `A_small_batch`). Conservation always holds: `total_arrivals == waiting_count + processing_count + total_completed`.

### Aggregation Note (Per-Run P95)

In the multi-seed summary table and `scenario_summary.json`, every metric column reports the **mean of per-run values across the 10 seeds** (alongside sample `std`, `min`, and `max` in JSON):

- `P95T` is the **mean of the 10 per-run 95th-percentile turnaround times** — **not** the pooled 95th percentile computed across all samples from all 10 seeds combined.
- Likewise, `MeanW`, `MedW`, and `MeanT` are averages of the per-run statistics across seeds.

## Mesa APIs Used & Experimental Limitations

| API | Module | Role | Stability |
|---|---|---|---|
| `Model`, `Agent` | `mesa` | Core simulation clock, RNG, agent registry, event list | Mesa 4.0 dev |
| `schedule_event`, `schedule_recurring` | `mesa.Model` | Arrivals, completions, timeouts | Mesa 4.0 dev |
| `run_until`, `run_for`, `time`, `rng` | `mesa.Model` | Continuous/segmented execution, clock, RNG | Mesa 4.0 dev |
| `Priority`, `Schedule`, `Event.cancel` | `mesa.time` | Tie-breaking, recurring bounds, cancellation | Mesa 4.0 dev |
| `Scenario` | `mesa.experimental.scenarios` | Validated frozen parameter dataclass | **Experimental** |
| `SolaraViz`, `Slider`, `update_counter` | `mesa.visualization` | Optional read-only UI (`labflow/app.py`) | Mesa 4.0 dev (viz extras) |

**Compatibility note:** Mesa `4.0.0a4.dev` is a pre-release development snapshot and is not published on PyPI. `mesa.experimental.scenarios.Scenario` may change signature or behavior in future Mesa 4.0 releases. For reproducible installation, this repository vendors the unmodified snapshot wheel in `vendor/` with SHA-256 verification and preserved Apache 2.0 notices (no Git commit SHA exists because the source was a ZIP snapshot).

## Installation and Setup

### Linux / macOS (Python 3.12+)

```bash
python3.12 -m venv .venv
source .venv/bin/activate

# Verify vendored Mesa wheel checksum
sha256sum vendor/mesa-4.0.0a4.dev0-py3-none-any.whl
# Expected: 9732c679984dac625a893be2e7277946c17e0be10314ae0254f7d6ff2910dc8a

# Install exact pinned core + test/lint dependencies
pip install -r requirements.txt

# Optional interactive Solara dashboard dependencies
pip install -r requirements-viz.txt
```

### Windows PowerShell (Python 3.12+)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# Verify vendored Mesa wheel checksum
Get-FileHash vendor\mesa-4.0.0a4.dev0-py3-none-any.whl -Algorithm SHA256
# Expected: 9732C679984DAC625A893BE2E7277946C17E0BE10314AE0254F7D6FF2910DC8A

# Install exact pinned core + test/lint dependencies
pip install -r requirements.txt

# Optional interactive Solara dashboard dependencies
pip install -r requirements-viz.txt
```

## Running Simulations, Experiments, Tests, and Dashboard

```bash
# Single 8-hour default run (seed=42)
python -m labflow.model

# Multi-seed policy comparison + CSV/JSON export
python -m labflow.experiments --output-dir results

# Test suite (skips test_app.py cleanly when viz extras are not installed)
pytest -v

# Linting and formatting checks
ruff check labflow tests
ruff format --check labflow tests

# Optional interactive Solara dashboard
solara run labflow/app.py
```

## Docker Execution (Reproducible, Non-Root)

The `Dockerfile` builds from `python:3.12-slim`, verifies the SHA-256 checksum of `vendor/mesa-4.0.0a4.dev0-py3-none-any.whl`, installs exact pinned headless dependencies, sets `PYTHONPATH=/app`, and runs as the non-root `labflow` user (`uid=1000`).

```bash
# Build image
docker build -t labflow:0.1.0 .

# Verify non-root user and run headless tests
docker run --rm labflow:0.1.0 id
docker run --rm labflow:0.1.0 pytest -v

# Run 30-run experiment suite (exports CSV and JSON to /tmp/labflow_results inside container)
docker run --rm labflow:0.1.0
```

Cross-platform parity between Windows 11 (`Python 3.12.10`) and Linux Docker (`Python 3.12.16`) was verified on all 30 runs: **exact JSON equality (`True`), 0 run diffs, max float diff `0.0`, and byte-for-byte identical LF-normalized CSV output**.

## Scenario Results and Trade-Offs

30 runs across 10 fixed seeds (`101, 202, 303, 404, 505, 606, 707, 808, 909, 1010`), horizon `480.0` min, `arrival_rate = 0.20` samples/min, `processing_duration = 20.0` min (`common_arrivals_verified: True`, all 30 runs conserved). A compact reproducible sample (summary + seed `101` runs) is checked in at [`examples/example_summary.json`](examples/example_summary.json).

*All wait/turnaround columns below are means of per-run statistics across the 10 seeds (see [Aggregation Note](#aggregation-note-per-run-p95)).*

| Policy | Config | Arr | Done | Wait | Proc | MeanW (min) | MedW (min) | MeanT (min) | P95T (min) | Util | Fill | MaxQ | Done/h |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `A_small_batch` | 2 analyzers, B=2, delay=10 | 91.7 | 81.1 | 6.6 | 4.0 | 20.19 | 18.61 | 39.69 | 62.32 | 0.904 | 0.960 | 10.7 | 10.14 |
| `B_larger_batch` | 2 analyzers, B=4, delay=30 | 91.7 | 85.0 | 1.1 | 5.6 | 8.11 | 6.26 | 28.16 | 44.23 | 0.467 | 0.980 | 4.9 | 10.62 |
| `C_increased_capacity` | 3 analyzers, B=2, delay=10 | 91.7 | 86.4 | 0.8 | 4.5 | 3.93 | 2.42 | 23.99 | 32.12 | 0.669 | 0.918 | 5.2 | 10.80 |

- **`A_small_batch`** has a nominal ceiling of 12 samples/hour (`2 × 2 × 3`). Timeout-triggered partial batches reduce fill rate to `0.960`, leaving little slack against Poisson bursts; utilization reaches `90.4%`, queues peak at `10.7`, and `6.6` samples remain waiting at hour 8 (right-censored from wait/TAT metrics).
- **`B_larger_batch`** doubles nominal capacity to 24 samples/hour with no extra hardware, cutting utilization to `46.7%` and mean turnaround to `28.16` min while lifting fill rate to `98.0%`. However, batch accumulation still averages `8.11` min of wait, and larger in-flight batches leave more samples mid-process at the horizon (`5.6`).
- **`C_increased_capacity`** keeps the small-batch rule and adds a third analyzer (18 samples/hour nominal). It achieves the lowest wait (`3.93` min mean), lowest mean per-run P95 turnaround (`32.12` min), and highest completed throughput (`10.80`/hr), at the cost of extra equipment and the lowest batch fill rate (`0.918`).

## Interactive Solara Dashboard Verification

Screenshots captured from a live local `solara run labflow/app.py` session verified with Playwright Chromium (`161.0.8219.4`, 0 console errors, 0 page errors):

| Initial State (`t = 0.0 min`, `seed = 42`) | After 12 Step Clicks (`t = 60.0 min`, `seed = 42`) |
|---|---|
| ![Initial dashboard](docs/dashboard_initial.png) | ![Running dashboard](docs/dashboard_running.png) |

| After Changing `Analyzers` Slider `2 → 3` and Clicking `Reset` |
|---|
| ![Reset dashboard with 3 analyzers](docs/dashboard_reset_3analyzers.png) |

Verified live behaviors:
- All 7 model parameters, `Reset`, `Play`, and `Step` controls render without errors.
- After 12 `Step` clicks (`render_interval=5`), `3/3` charts redraw and displayed metrics match the headless Python model (`seed=42, t=60.0 min`: Arrivals `7`, Completed `4`, Waiting `3`, Processing `0`, Mean wait `9.93 min`, Median wait `7.36 min`, Mean TAT `29.93 min`, P95 TAT `43.25 min`, Fill rate `1.00`, Throughput `4.00 / hr`).
- Updating `Random Seed` to `99` and clicking `Reset` resets time/counts to `0`; 6 subsequent `Step` clicks match headless `LabFlowModel(rng=99).run_until(30.0)` (`Arrivals: 5`, `Completed: 0`, `Waiting: 1`, `Processing: 4`, `Mean wait: 14.05 min`, `Mean TAT: n/a`).
- Moving the `Analyzers` slider from `2` to `3` and clicking `Reset` renders `A1 (IDLE)`, `A2 (IDLE)`, and `A3 (IDLE)` on the utilization chart.

## Technical Limitations

- Single-stage FIFO workflow without sample types, STAT priorities, rework, loading overhead, or analyzer failures.
- Fixed batch processing duration independent of batch size.
- Finite 8-hour horizon starting empty (transient startup + right-censoring at horizon, not steady-state Erlang formulas).
- Experimental `mesa.experimental.scenarios.Scenario` API may evolve across Mesa 4.0 releases.
- `solara` dashboard play-mode continuous animation was not long-run stress-tested; verification covered initial load, stepping, parameter changes, `Reset`, and chart updates.

## Licensing and Notices

LabFlow is licensed under the [Apache License 2.0](LICENSE). Third-party notices and the upstream Apache 2.0 license/notice for the vendored Mesa `4.0.0a4.dev` wheel are preserved in [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md), [`vendor/MESA_LICENSE`](vendor/MESA_LICENSE), and [`vendor/MESA_NOTICE`](vendor/MESA_NOTICE).

## AI Assistance Disclosure

This standalone project was scaffolded, implemented, reviewed, and verified with AI coding assistance (Gemini / Antigravity) guided by the repository owner's specification and Mesa `4.0.0a4.dev`'s `AGENTS.md` and `CONTRIBUTING.md`. All code, tests, screenshots, and reported metrics should be reviewed and understood directly by the maintainer before publication. No upstream Mesa repositories were modified, and no GitHub issues or pull requests were opened automatically.
