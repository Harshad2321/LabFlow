# LabFlow validation against Mesa 4.0

## Environment and baseline

The stable LabFlow snapshot is `9804505`, preserved on `main`. Validation work is on `labflow/mesa-validation`. The two Mesa builds were tested on Windows x64 with CPython 3.12.10, NumPy 2.6.0 and the repository's pinned core and visualization dependencies.

| Mesa build | Reproducible identity |
| --- | --- |
| Bundled | Wheel `mesa-4.0.0a4.dev0-py3-none-any.whl`, SHA-256 `9732c679984dac625a893be2e7277946c17e0be10314ae0254f7d6ff2910dc8a`. The snapshot has no recorded Git SHA. |
| Main | `262a8940dc49e695727c1d45342cc8dfc6af64a9`, the main head resolved at the start of this validation. |

Both builds report `4.0.0a4.dev` at runtime. Verify `mesa.__file__` to distinguish them. See the [Mesa architecture and API overview](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/docs/overview.md), [developer guide](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/docs/development/index.md), [contribution guidelines](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/CONTRIBUTING.md), and [AI contributor guidance](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/AGENTS.md).

### Test and experiment results

| LabFlow code | Mesa build | Pytest result | Test wall time | Experiment wall time |
| --- | --- | --- | --- | --- |
| Stable | Bundled | 37 passed | 9.67 s | 2.22 s, 30 runs exported |
| Stable | Main | 30 passed, 7 failed | 6.09 s | 2.12 s, failed during model initialization |
| Scheduling changes | Bundled | 38 passed | 5.83 s | 2.11 s, 30 runs exported |
| Scheduling changes | Main | 38 passed | 6.28 s | 2.27 s, 30 runs exported |

These are single wall-clock measurements, including Python startup. All seven stable failures on main, including the dashboard smoke test, came from the same `TypeError` when the recurring scheduler passed the additional `time` argument. Both suites after the change ran the dashboard smoke test.

The bundled baseline reproduced the mean per-run waiting times over ten seeds. Policy A returned **20.19 min**, B **8.11 min**, and C **3.93 min**. Both updated runs produced byte-identical CSV and JSON exports and matched every arrival timestamp and event-log entry in all 30 bundled baseline runs. Each successful sweep verified common arrival streams across policies, and every run conserved samples.

## Scheduling changes

- The interval callback accepts the scheduling time as an optional argument. Main passes `(model, time)` after PR #5292, and the bundled wheel passes `(model)`. The constant-rate Poisson process still draws one exponential interval per callback from the model RNG. [Mesa PR #5292](https://github.com/mesa/mesa/pull/5292)
- LabFlow owns one pending timeout. Full-batch dispatch cancels it before removing the FIFO head. A timeout callback clears its own handle before dispatching the partial batch. Mesa clears a canceled event's callback and skips canceled events when dequeuing, so the generation token and stale-event branches were redundant. The `stale_timeout_ignored_count` export column stays at zero for schema compatibility. The scheduler regression passed on both Mesa builds before and after token removal. [Community feedback](https://github.com/mesa/mesa/discussions/5407), [Mesa event implementation](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/mesa/time/events.py)
- Both `Model` constructors schedule the default one-unit `step()` even when a subclass inherits the empty method. Public run controls apply to the entire simulation, and canceling a recurring event requires its handle. The constructor exposes no flag or public handle for the default schedule. LabFlow keeps one call to `_default_schedule.cancel()` to run solely on laboratory events. [Lifecycle discussion](https://github.com/mesa/mesa/discussions/4977), [Mesa model implementation](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/mesa/model.py#L230)

## Phase 3 — Fractional event times

All observations below matched on CPython **3.12.10** with the bundled wheel (SHA-256 above, source commit unrecorded) and Mesa main **`262a8940dc49e695727c1d45342cc8dfc6af64a9`**. These are LabFlow reproductions and controls for the known Mesa floating-point issue. The issue thread already covers recurrence drift and boundary handling, and discusses priority changes when recurring timestamps drift. clarkf19 is coordinating a fix with AshNicolus in that thread. [Mesa #4145](https://github.com/mesa/mesa/issues/4145), [Recurring endpoint #4137](https://github.com/mesa/mesa/issues/4137)

### Timeout and arrival at the same decimal time

Under the workload's decimal clock, the first sample's timeout is due at `0.8` and the second sample arrives at `0.8`. LabFlow gives arrivals precedence over timeouts at a shared time, so the expected outcome is one full batch. The exact-float tie and scaled integer-tenths runs serve as controls.

```python
from labflow.model import LabFlowModel

for arrivals, delay, duration, horizon in (
    ((0.7, 0.8), 0.1, 0.2, 2.0),
    ((0.7, 0.7 + 0.1), 0.1, 0.2, 2.0),
    ((7, 8), 1, 2, 20),
):
    model = LabFlowModel(
        rng=42, n_analyzers=1, batch_capacity=2, arrival_times=arrivals,
        max_batching_delay=delay, processing_duration=duration,
        simulation_duration=horizon,
    )
    model.run_horizon()
    print(model.event_log)
    print([batch.sample_ids for batch in model.batch_records.values()])
    print(model.get_metrics())
```

| Workload | Batch composition and start time | Mean / median wait (min) | P95 turnaround (min) | Fill rate | Utilization |
| --- | --- | ---: | ---: | ---: | ---: |
| Fractional | Sample 2 at `0.7999999999999999`, sample 3 at `1.0`, both by timeout | 0.15 / 0.15 | 0.395 | 50% | 20% |
| Exact-float tie | Samples 2 and 3 at `0.7999999999999999` | 0.05 / 0.05 | 0.295 | 100% | 10% |
| Integer tenths | Samples 2 and 3 at tick `8` | 0.05 / 0.05 | 0.295 | 100% | 10% |

LabFlow computes the timeout as `0.7 + 0.1`, which is one representable float below the literal `0.8`. Mesa compares timestamps before priority, so the lower-priority timeout fires first. With exactly equal floats, arrival priority works and the full batch cancels the timeout. The same two samples complete and are conserved in all three runs. In this workload the timestamp difference triples mean waiting time and doubles analyzer busy time. The integer control scales every time input by ten and divides duration-based metrics by ten for comparison. Mesa still stores clock values as floats, and these small whole-number times are exactly representable. See `LabFlowModel._ensure_timeout_for_head` in [`labflow/model.py`](../labflow/model.py), bundled `mesa/time/events.py:248–254`, and [main `Event.__lt__`](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/mesa/time/events.py#L274-L280).

### Completion due at the decimal horizon

Under decimal arithmetic, a batch starting at `0.1` and taking `0.2` is due at the inclusive horizon `0.3`. The integer control tests the corresponding exact boundary at tick `3`.

```python
from labflow.model import LabFlowModel

for arrival, duration, horizon in ((0.1, 0.2, 0.3), (1, 2, 3)):
    model = LabFlowModel(
        rng=42, n_analyzers=1, batch_capacity=1, arrival_times=(arrival,),
        processing_duration=duration, simulation_duration=horizon,
    )
    model.run_horizon()
    print(model.time, model.total_completed, model.processing_count,
          model.p95_turnaround_time)
    if horizon == 0.3:
        model.run_until(0.1 + 0.2)
        print(model.time, model.total_completed, model.processing_count)
```

At `0.3`, the fractional run reports zero completions, one sample processing, no P95 turnaround, and zero throughput. Continuing to `0.30000000000000004` executes the pending completion and preserves sample conservation. At tick `3` the integer workload completes within the horizon and reports a turnaround of two ticks. A batch rounded just beyond a reporting cutoff can therefore depress throughput and exclude samples from turnaround statistics. `Analyzer.start_batch` schedules completion relative to the clock in [`labflow/agents.py`](../labflow/agents.py). Mesa forms `now + after` and uses `event.time <= until`, at bundled `mesa/model.py:695–696` and `:350`, and in [main `schedule_event`](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/mesa/model.py#L681-L682) and [main `_advance_time`](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/mesa/model.py#L344-L346).

### Recurring interval drift and endpoint handling

The expected decimal grid for interval `0.1` places tick 3 at `0.3` and tick 1,000 at `100.0`. A callback at an inclusive schedule or run boundary should occur on that grid. This Mesa-only reproduction uses fixed intervals so sampling variation plays no role.

```python
from mesa import Model
from mesa.time import Schedule

for interval, count, end, horizon in (
    (0.1, 1000, None, 100.0),
    (0.1, None, 0.3, 0.3),
    (0.1, None, None, 0.3),
    (1, 1000, None, 1000),
):
    model = Model(rng=42)
    times = []

    def tick():
        times.append(model.time)

    generator = model.schedule_recurring(tick, Schedule(interval=interval, count=count, end=end))
    model.run_until(horizon)
    print(len(times), times[:3], times[-1], generator.next_scheduled_time)
```

- The count-limited decimal workload runs all 1,000 callbacks. Tick 3 runs at `0.30000000000000004` and tick 1,000 at `99.9999999999986`. The integer control runs all 1,000, with ticks 3 and 1,000 exactly on their grid.
- `Schedule(end=0.3)` drops the third callback because its computed time exceeds the schedule end. Advancing the model past `0.3` cannot recover it. With no schedule end, `run_until(0.3)` also sees only two callbacks, but advancing to the computed time executes the queued third callback.
- A periodic specimen feed or dispatch check can therefore miss its final callback or reach an event shared with another process at a slightly different time. LabFlow's stochastic arrivals draw fresh intervals, so this fixed-grid result does not measure drift of the Poisson workload. The recurring scheduler adds to the current time and compares the result against `end` at bundled `mesa/time/events.py:555` and `:571`, and in [main `_schedule_following`](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/mesa/time/events.py#L583-L603).

[`tests/test_fractional_scheduling.py`](../tests/test_fractional_scheduling.py) captures these observations as characterization tests alongside the exact-tie and integer controls. An upstream correction that changes a fractional trace should fail the corresponding assertion and prompt a review of the expected result. Phase 3 adds tests and documentation only.

The nine focused cases passed on both builds. The full suite passed all 47 tests in 5.48 s with the wheel and 4.99 s with pinned main, as reported by pytest.

## Phase 4 — Scenario execution

The optional Mesa runner creates one `ExperimentScenario` per policy and seed, using the policy index as `scenario_id` and the seed's position as `replication_id`. Each replication supplies the original seed directly to Mesa's `rng` argument. Independently spawning children from separate policy seeds would change the original experiment design. Each worker returns the exact arrival timestamps with its metrics, and LabFlow verifies paired streams across policies before reporting a complete paired sweep. [Mesa scenario-runner tracking issue](https://github.com/mesa/mesa/issues/3768)

`LabFlowRunConfiguration` runs each model to its scenario's horizon, stops it, and extracts one typed results row. Mesa main accepts Arrow tables and has a bulk `to_arrow` read. The wheel accepts pandas frames and exposes per-run reads, which can reread session data for each run. Keep the same Mesa build when reopening a store. The cross-version verification compares separate stores and exported results. [Pinned Mesa runner](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/mesa/experimental/scenarios/runner.py), [Pinned DiskStore](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/mesa/experimental/scenarios/disk_store.py)

Sequential execution defaults to `InMemoryStore`. Providing `--store-dir` uses `DiskStore`, and `--workers 2` or higher adds a `ProcessPoolExecutor`. Resume reloads the design and uses Mesa's default recovery policy for pending, aborted, and write-failed runs. Model failures stay visible in the report. The JSON records the expected run count and the IDs, origin, exception type, message, and traceback of failed runs. Aggregates use successful runs and expose their count per policy. The original manual runner remains the default and retains its existing export schema.

- **Repeatability and exports.** On both pinned Mesa builds, the sequential and two-worker CLI sweeps each exported all 30 unique policy and seed combinations. All four CSV files were byte-identical, as were all four JSON files. The scientific rows and aggregates matched the bundled manual baseline. The process-pool test also compared stored arrival timestamps against the manual model for every run in an independent nine-run sweep.
- **Recovery.** The test injects a `KeyboardInterrupt` into a sequential DiskStore sweep after its first successful run. Reopening shows one success and five pending runs. Two process workers finish the five pending runs, reproducing the uninterrupted sweep. The status log records five additional successes, and a second resume appends none.
- **Failures.** An injected runtime error in a worker produced one `FAILED` record and five successful exports. Reopening the store showed the same failed run ID, and the JSON included the original exception and traceback. LabFlow reported pairing as unverified for the incomplete sweep. A separate empty-workload test verified that no-arrival streams and null waiting metrics round-trip on disk.

All 51 tests passed on both builds (14.94 s on the wheel and 12.75 s on main, reported by pytest). Recovery was exercised at a run boundary with an injected interruption.

```powershell
& $python -m labflow.experiments --runner mesa --output-dir results/mesa-sequential
& $python -m labflow.experiments --runner mesa --workers 2 --store-dir results/mesa-store --output-dir results/mesa-parallel
& $python -m labflow.experiments --runner mesa --resume --workers 2 --store-dir results/mesa-store --output-dir results/mesa-resumed
& $python -m pytest -q tests/test_experiments.py
```

## Phase 5 — Dynamic laboratory

The dynamic simulator runs alongside the original constant-rate model. Each of 30 workload seeds (`101` through `130`) defines one synthetic eight-hour shift. The five policies receive the same immutable arrival timestamps, emergency flags, failure windows, and maintenance windows for that seed. Separate NumPy RNG streams generate arrivals, emergency flags, and each analyzer's failure calendar. Dispatch draws no random numbers. These parameters describe a synthetic experiment and have no calibration to an operating laboratory.

### Workload and operating assumptions

- Demand is piecewise Poisson over minutes `0–90`, `90–210`, `210–330`, `330–420`, and `420–480`, at rates of **0.18, 0.52, 0.25, 0.46, and 0.18 samples/min**, respectively. Arrival counts are Poisson in each block and conditional arrival times are uniform over its `1/64`-minute ticks. Each arrival independently has a 12% emergency probability.
- Two identical analyzers hold up to four samples per batch. Every batch requires 18 productive minutes regardless of fill. The shift starts empty, has no warm-up or drain period, and keeps every arrival even when capacity is saturated.
- Analyzer A1 has maintenance at minutes 170–190 and A2 at 335–355. Breakdowns follow independent exogenous exponential uptime draws with mean 135 minutes, rounded to the same tick grid with a minimum of one tick. Repairs last a uniformly sampled whole number of minutes from 8 through 25. Breakdown clocks run in calendar time from the preceding repair, including idle and planned-maintenance time. Dispatch decisions therefore leave the outage workload paired across policies.
- An outage blocks new batches and pauses a loaded batch in place. Samples neither move to another analyzer nor restart their processing. Overlapping outages hold the batch until all outages end. Completions execute before outage and arrival events at an equal timestamp. A dispatch check runs after all those events. This grants no policy knowledge of future breakdowns.

### Dispatch rules

| Policy | Rule |
| --- | --- |
| FIFO | Dispatch immediately when work and an analyzer are available. Take up to four waiting samples in arrival order. |
| Fixed-size with timeout | Wait for four samples or until the oldest queued sample has waited 12 minutes, then dispatch in arrival order. |
| Priority-aware | Apply the fixed-size/timeout rule, dispatch immediately when an emergency is waiting, and load emergency samples first. Preserve FIFO within each class. Loaded batches keep their analyzer across outages. |
| Adaptive batching | Dispatch a full batch immediately. For a partial queue, divide the 12-minute delay by the number waiting and compare it with the oldest sample's wait. Load in FIFO order. |
| Availability-aware allocation | Apply the fixed-size/timeout rule. Among idle, online analyzers, choose the one with the most time until its next planned maintenance, breaking ties by analyzer order. |

All five policies dispatch only on online, idle analyzers. Timeouts become eligible while all analyzers are busy or down and dispatch can start once capacity is available.

### Metric definitions and reproduction

The reported values are unweighted means of per-shift metrics. Mean, median, and emergency waiting times include started samples. P95 turnaround includes completed samples and counts time paused inside the analyzer. Throughput divides completions by eight hours. Utilization divides productive analyzer minutes, including productive time on unfinished batches, by 960 scheduled analyzer-minutes per shift. Batch fill is the mean fraction of capacity filled at batch start. Peak queue is the maximum number waiting, including all same-time arrivals before dispatch. Unfinished samples include queued and loaded samples at closing, including paused batches. Conservation checks that each arrival occurs exactly once in the waiting queue, a loaded batch, or the completed list, with a matching state.

| Policy | Mean wait (min) | Median wait (min) | P95 turnaround (min) | Completed/hr | Utilization | Fill | Peak queue | Emergency wait (min) | Unfinished | Conserved runs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| FIFO | 36.28 | 38.73 | 88.76 | 18.28 | 82.20% | 85.38% | 29.53 | 36.44 | 14.83 | 30/30 |
| Fixed-size with timeout | 33.35 | 34.75 | 85.50 | 18.44 | 74.25% | 94.83% | 27.77 | 32.82 | 13.53 | 30/30 |
| Priority-aware | 33.94 | 35.59 | 90.85 | 18.40 | 75.77% | 92.62% | 28.30 | 6.50 | 13.90 | 30/30 |
| Adaptive | 35.27 | 37.38 | 88.04 | 18.31 | 77.39% | 90.78% | 28.83 | 34.85 | 14.60 | 30/30 |
| Availability-aware | 33.80 | 35.60 | 85.97 | 18.45 | 74.13% | 94.84% | 28.20 | 33.21 | 13.47 | 30/30 |

The 30 workloads contained 4,832 arrivals in total, averaging 161.07 arrivals, 19.17 emergency arrivals, and 6.50 breakdowns per shift. The priority-aware policy started an average of 19.07 emergency samples per shift and cut their mean wait to 6.50 minutes. The fixed-size policy started 18.33 emergency samples per shift, with 32.82 minutes of mean emergency wait and the lowest overall mean wait and P95 turnaround in this experiment. The availability-aware policy had the smallest unfinished count, by 0.07 samples per shift compared with fixed-size batching. The table describes these synthetic runs. Statistical uncertainty and generalization across other workloads were outside this comparison.

On CPython 3.12.10, all **57 tests** passed on the bundled wheel and pinned Mesa main. Each build completed 150 conserved policy runs. The per-run CSV, summary CSV, and JSON matched byte-for-byte across builds. The original 30-run baseline CSV and JSON also matched the Phase 1 reference byte-for-byte. AI assistance was used in implementation, testing, and reporting.

```powershell
& $python -m labflow.dynamic_experiments --output-dir results/dynamic
& $python -m pytest -q tests/test_dynamic.py
```

## Phase 6 — Lifecycle, recorders, and retention

Tests and probes used CPython 3.12.10 on the bundled wheel and on pinned Mesa main `262a8940dc49e695727c1d45342cc8dfc6af64a9`. The [reliability tests](../tests/test_mesa_reliability.py) contain 15 passing cases on each build. The full suite passed all 72 tests in 14.07 s on the wheel and 13.21 s on main, including the earlier event ordering, cancellation, fractional-clock, scenario, process-pool, and interrupted-store checks. Phase 6 adds tests and documentation.

| Check | Result on both builds | Related upstream work |
| --- | --- | --- |
| Closing a run | `run_until()` preserved a resumable model. `stop()` in an event finished that callback, skipped a lower-priority arrival at the same time, and recorded the final post-callback state. Reentrant run calls and advancing or scheduling after a stop raised. Stopping twice added no row. | [Lifecycle discussion #4977](https://github.com/mesa/mesa/discussions/4977), [stop implementation #4905](https://github.com/mesa/mesa/pull/4905), [roadmap #3132](https://github.com/mesa/mesa/issues/3132) |
| Pause and continuation | A recurring event at minute 2 was paused at 3 and resumed at 7 with interval 2. It next ran at 9, and canceling prevented execution at 11. Segmented dynamic runs crossing a breakdown and repair matched uninterrupted event logs, batches, and metrics. | [Generator lifecycle #4177](https://github.com/mesa/mesa/pull/4177), [lifecycle discussion #4977](https://github.com/mesa/mesa/discussions/4977) |
| Recording and output integrity | Seven hand-checked inventory snapshots and five uniquely identified arrival rows matched between direct and segmented runs and across memory, JSON, Parquet, and SQLite. The minute-6 snapshot appeared after `stop()`. A `TIME_ADVANCING` observer that stopped at minute 1 kept the arrivals at that minute and recorded no later rows. Duplicate Parquet registration in the same folder raised and preserved the original file. | [Recorder tracker #4165](https://github.com/mesa/mesa/issues/4165), [stop during time advance #4974](https://github.com/mesa/mesa/pull/4974), [recorder redesign #5168](https://github.com/mesa/mesa/pull/5168) |
| Off-grid terminal ledger | With a one-minute recording interval, an arrival at `0.25` was still in the table when the shift stopped at `0.5`. The automatic recording contained zero rows. `record_now("arrivals")` after the stop captured exactly one row at `0.5`. The current Recorder contract records grid points automatically; use `record_now()` on `RUN_ENDED` for off-grid terminal data. | [Recorder API](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/docs/apis/experimental.md#L186-L205), [older DataRecorder final-table behavior #5093](https://github.com/mesa/mesa/pull/5093) |
| Copy isolation | A deep copy with a completion and timeout pending, and a deep copy made during a dynamic breakdown, advanced independently of their originals. The copies matched the original traces or batch records after continuation. The probes used LabFlow's nonspatial models. | [Copy and pickle tracker #4023](https://github.com/mesa/mesa/issues/4023) |
| Resource cleanup | A file-backed SQLite connection remained usable after `model.stop()` and rejected queries after explicit recorder closure. Recorded rows remained readable by opening the database independently. | [Recorder and model cleanup #5408](https://github.com/mesa/mesa/issues/5408), [closed model cleanup proposal #4930](https://github.com/mesa/mesa/pull/4930) |

### SQLite parent directory compatibility

With a fresh directory and a missing `new` subdirectory, the bundled wheel raised `sqlite3.OperationalError: unable to open database file`. Pinned main created both the parent and database file. This matches the existing report and its fix. The portable integrity tests explicitly create the output directory. [Mesa #5389](https://github.com/mesa/mesa/issues/5389), [fix #5390](https://github.com/mesa/mesa/pull/5390), [main SQLRecorder constructor](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/mesa/experimental/data_collection/recorders.py#L786-L818)

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from mesa.experimental.data_collection import SQLRecorder
from labflow.model import LabFlowModel

with TemporaryDirectory() as directory:
    db_path = Path(directory) / "new" / "lab.sqlite"
    with SQLRecorder(LabFlowModel(rng=42), db_path=db_path):
        print(db_path.is_file())
```

### Repeated-run retention

Each build ran 30 independent LabFlow shifts per retention mode in separate Python processes, with seeds `0–29` and a `total_arrivals` snapshot every ten minutes. After a warm-up, `tracemalloc` measured current Python allocations following `gc.collect()` at shifts 10, 20, and 30. Weak references checked one model, recorder, and sample per shift. The byte counts include retained Python objects and bookkeeping. Native Arrow buffers and process RSS are outside these measurements.

| Retained result | Models, recorders, and tracked samples alive after 30 shifts, both builds | Wheel Python bytes | Main Python bytes |
| --- | --- | ---: | ---: |
| Nothing | 0 of each | 47,726 | 50,180 |
| Mesa `Dataset` | 30 of each | 2,878,122 | 2,889,568 |
| Materialized Arrow table | 0 of each | 230,084 | 232,736 |

With datasets retained, live model counts grew from 10 to 20 to 30. Clearing the stored results and collecting released all tracked objects on both builds. Retaining detached Arrow tables left no models, recorders, or tracked samples alive after collection. `Dataset` owns the recorder and the recorder and tracked state hold the model. This is documented retention and matches the open cleanup discussion. [Dataset implementation](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/mesa/experimental/data_collection/baserecorder.py#L137-L194), [Mesa #5408](https://github.com/mesa/mesa/issues/5408), [related recorder API work #5414](https://github.com/mesa/mesa/pull/5414)

Reproduce the object counts by running each `keep` setting in a fresh process on each build:

```python
import gc
from weakref import ref

from mesa.experimental.data_collection import Recorder
from labflow.model import LabFlowModel

keep = "dataset"  # Also run with "arrow" and "none".
held = []

def shift(seed):
    model = LabFlowModel(rng=seed)
    recorder = Recorder(model)
    dataset = recorder.record(model.states.track_model("counts", "total_arrivals"), interval=10)
    model.run_horizon()
    model.stop()
    if keep == "dataset":
        held.append(dataset)
    elif keep == "arrow":
        held.append(dataset.to_arrow())
    return ref(model), ref(recorder), ref(model.all_samples[0])

refs = [shift(seed) for seed in range(30)]
gc.collect()
print([sum(group[index]() is not None for group in refs) for index in range(3)])
held.clear()
gc.collect()
print([sum(group[index]() is not None for group in refs) for index in range(3)])
```

AI assistance was used to review the upstream issues, author the local tests, run the probes, and document the results.

## Phase 7 — Scenario benchmarks

The benchmark paired two baseline policies, `A_small_batch` and `B_larger_batch`, so every tested workload contained the exact requested number of runs with equal replication counts per policy. The 30, 100, 500, and 1,000-run workloads used the first 15, 50, 250, and 500 seeds from the sequence beginning at `10001`. Each simulation used the original 480-minute horizon. This is a benchmark of LabFlow's lightweight scenario workflow. The dynamic laboratory has a different workload and was outside this timing matrix.

Sequential mode used the calling process. Parallel mode used a four-worker `ProcessPoolExecutor`. Both modes used a fresh `DiskStore` with Mesa's default durability setting, and each measured trial launched a fresh Python process. The three repetitions alternated which execution mode ran first. Trials ran serially on the same machine and used distinct local directories. Disk and operating-system caches were not flushed.

The machine was an Intel Core i7-13620H with 10 physical cores, 16 logical processors available to the process, and approximately 15.63 GiB of system memory reported by `psutil`. It ran Windows 11 26H2 build 26300, CPython 3.12.10, NumPy 2.6.0, pandas 3.1.2, PyArrow 27.0.0, and psutil 7.2.2. The Mesa builds were the bundled wheel and pinned main `262a8940dc49e695727c1d45342cc8dfc6af64a9`.

**Wall time** starts when the trial process launches and ends when it exits. It includes imports, execution, worker shutdown, DiskStore readback, and CSV/JSON export. The harness separately records the sweep plus readback and the export stage. **Throughput** divides the number of runs by wall time. **Peak memory** is the maximum observed sum of simultaneous resident memory (RSS) for the trial process and its descendants. The observer waits up to 25 ms between samples, plus enumeration time; it can miss brief peaks. Shared pages may be counted more than once in the sum. The JSON/CSV integrity checks run afterward and are outside the measurements.

```powershell
& $python -m labflow.scenario_benchmark --output-dir results/benchmark --mesa-source .venv/mesa-main
```

The command saves individual measurements to `trials.jsonl`, machine details to `environment.json`, and each trial's outputs, DiskStore, and log to its own folder. The output directory must be fresh. Each trial checks the expected scenario/replication IDs, exact run count, paired arrivals, conservation, and CSV/JSON row equality. Hashes compare the complete exports for each size across builds, modes, and repetitions.

LabFlow reads results through the public store API on each build. The wheel uses one retrieval per run and may reread worker streams on each lookup. Pinned main uses a bulk Arrow read. The benchmark includes both readback paths as used by LabFlow. It does not time the event engine or storage readback in isolation.

### Measured results

Each row summarizes three repetitions. Wall time shows the median and full observed range. Peak RSS shows the median sampled peak and the largest sampled peak. Throughput is the median completed runs per wall-clock second.

| Runs | Mesa build | Workers | Wall time, s (range) | Peak RSS, MiB (largest) | Runs/s |
| ---: | --- | ---: | ---: | ---: | ---: |
| 30 | Bundled | 1 | 4.98 (4.23–7.17) | 137.4 (137.6) | 6.03 |
| 30 | Bundled | 4 | 8.98 (8.78–10.84) | 614.4 (614.5) | 3.34 |
| 30 | Pinned main | 1 | 4.73 (4.33–5.56) | 137.4 (138.4) | 6.35 |
| 30 | Pinned main | 4 | 9.58 (8.59–9.79) | 602.5 (602.6) | 3.13 |
| 100 | Bundled | 1 | 6.28 (6.15–6.58) | 138.0 (138.3) | 15.92 |
| 100 | Bundled | 4 | 9.95 (9.88–10.49) | 615.7 (615.7) | 10.05 |
| 100 | Pinned main | 1 | 4.49 (3.22–5.06) | 137.7 (138.1) | 22.27 |
| 100 | Pinned main | 4 | 8.82 (7.76–9.01) | 603.6 (604.0) | 11.34 |
| 500 | Bundled | 1 | 17.36 (17.09–27.77) | 142.3 (143.2) | 28.81 |
| 500 | Bundled | 4 | 19.94 (19.83–25.11) | 618.8 (618.8) | 25.08 |
| 500 | Pinned main | 1 | 5.21 (5.21–6.27) | 142.0 (142.2) | 95.98 |
| 500 | Pinned main | 4 | 7.12 (7.10–7.52) | 609.0 (609.8) | 70.24 |
| 1,000 | Bundled | 1 | 56.50 (56.30–56.60) | 153.7 (154.2) | 17.70 |
| 1,000 | Bundled | 4 | 53.84 (53.21–54.03) | 621.5 (622.8) | 18.57 |
| 1,000 | Pinned main | 1 | 7.47 (7.38–7.75) | 157.4 (157.8) | 133.80 |
| 1,000 | Pinned main | 4 | 7.61 (7.43–7.78) | 612.5 (613.4) | 131.40 |

All **48 trials** completed, for **19,560 successful runs** in total. Each trial returned exactly one row per expected run ID. Every run conserved samples, and each sweep verified paired arrival streams. For each workload size, all 12 trials produced byte-identical CSV and JSON files across both builds, both execution modes, and all repetitions.

Sequential execution had the lower median wall time in seven of eight build-and-size comparisons. At 1,000 runs on the wheel, the four-worker pool's median was 2.66 seconds lower, with roughly four times the sampled peak RSS. At 1,000 runs on pinned main, the observed time ranges overlapped and the sequential median was 0.14 seconds lower. These are end-to-end measurements for this workload and machine. AI assistance was used to implement the harness, run the measurements, and document the results.

## Reproduce on Windows PowerShell

Run from the LabFlow repository root with Python 3.12.10. The two Mesa runs share the exact same dependency pins. The source checkout takes precedence on `PYTHONPATH` for the upstream run.

```powershell
python -m venv .venv/pinned
$python = (Resolve-Path .venv/pinned/Scripts/python.exe).Path
& $python -m pip install -r requirements.txt -r requirements-viz.txt
& $python -m pip check
git clone --revision=262a8940dc49e695727c1d45342cc8dfc6af64a9 --depth 1 https://github.com/mesa/mesa.git .venv/mesa-main
$upstream = (Resolve-Path .venv/mesa-main).Path

git archive --format=zip --output=.venv/stable.zip 9804505
Expand-Archive -LiteralPath .venv/stable.zip -DestinationPath .venv/stable

function Test-LabFlowMesa($label) {
    & $python -c 'import mesa, sys; print(sys.version); print(mesa.__version__, mesa.__file__)'
    Measure-Command { & $python -m pytest -q --durations=5 | Out-Host }
    "pytest exit code $LASTEXITCODE"
    Measure-Command { & $python -m labflow.experiments --output-dir "results/$label" | Out-Host }
    "experiment exit code $LASTEXITCODE"
}

$priorPythonPath = $env:PYTHONPATH
try {
    Push-Location .venv/stable
    try {
        $env:PYTHONPATH = $null
        Test-LabFlowMesa baseline-bundled
        $env:PYTHONPATH = $upstream
        Test-LabFlowMesa baseline-upstream
    } finally { Pop-Location }
    $env:PYTHONPATH = $null
    Test-LabFlowMesa validation-bundled
    $env:PYTHONPATH = $upstream
    Test-LabFlowMesa validation-upstream
} finally { $env:PYTHONPATH = $priorPythonPath }
```

For Phase 3 alone, run `& $python -m pytest -q tests/test_fractional_scheduling.py` with `PYTHONPATH` cleared for the wheel and set to `$upstream` for main.

AI assistance was used to review the APIs, edit LabFlow and its tests, run the verification commands, and draft this report.
