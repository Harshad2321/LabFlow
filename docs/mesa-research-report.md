# LabFlow research report for Mesa 4.0

LabFlow uses synthetic laboratory batching to test whether event ordering, pause and continuation, paired scenario execution, and data recording preserve model outcomes. Laboratory dispatch depends on the samples waiting at a deadline, so a scheduling difference can change a batch and its performance metrics even when every sample is conserved.

The validation used CPython 3.12.10 on Windows with two Mesa builds. The bundled wheel is `mesa-4.0.0a4.dev0-py3-none-any.whl`, SHA-256 `9732c679984dac625a893be2e7277946c17e0be10314ae0254f7d6ff2910dc8a`, with no recorded source commit. The upstream checkout was pinned to `262a8940dc49e695727c1d45342cc8dfc6af64a9`. The [validation log](mesa-validation.md) contains test counts, source locations, assumptions, reproduction commands, and benchmark measurements. The baseline is preserved in LabFlow commit `9804505`.

## 1. Verified upstream bugs without a matching report

This validation established no previously unreported Mesa bug. Every confirmed upstream defect had a matching issue or fix. The fractional timeout case adds a laboratory-specific outcome and a small one-off scheduler reproduction to the existing floating-point work.

## 2. Known upstream behavior and issues reproduced

| Finding | Evidence | Upstream status |
| --- | --- | --- |
| Fractional timeout changes batch composition | On both builds `0.7 + 0.1` yielded `0.7999999999999999`. The timeout ran before the arrival at `0.8`, leaving two one-sample batches. Matching float timestamps and integer tenths both yielded one full batch. Mean wait was 0.15 minutes for the split and 0.05 minutes for the controls. | [Floating-point time #4145](https://github.com/mesa/mesa/issues/4145) already covers decimal ties changing priority order. |
| Fractional horizon defers completion | Both builds left a sample processing at horizon `0.3`. Continuing to `0.30000000000000004` executed the completion. The integer-time control completed at its horizon. | [Floating-point time #4145](https://github.com/mesa/mesa/issues/4145) tracks boundary comparisons. |
| Fixed recurrence drifts and can miss its endpoint | Both builds ran the 1,000th `0.1` tick at `99.9999999999986`. `Schedule(end=0.3)` omitted tick three. An open-ended schedule held at `run_until(0.3)` still had tick three queued. | [Floating-point time #4145](https://github.com/mesa/mesa/issues/4145), [recurring endpoint #4137](https://github.com/mesa/mesa/issues/4137) |
| SQLite requires an existing directory in the wheel | Using a database path with a missing parent raised `sqlite3.OperationalError` on the wheel. Pinned main created the parent and database. | [SQLite directory #5389](https://github.com/mesa/mesa/issues/5389), [fix #5390](https://github.com/mesa/mesa/pull/5390) |
| `Dataset` retains the stopped model | Keeping 30 datasets retained all 30 models on both builds, after garbage collection. Clearing those datasets released every tracked model. Holding only materialized Arrow tables retained zero models. | Documented ownership behavior and an open API design question. [Recorder cleanup #5408](https://github.com/mesa/mesa/issues/5408) |
| Recording at the terminal time | On both builds, `stop()` committed a terminal snapshot on a recording grid point. A stop between grid points left pending table rows outside the recorded dataset until explicit `record_now()`. Stops during a pending advance kept the actual stop-time arrivals. | The off-grid behavior follows the [Recorder contract](https://github.com/mesa/mesa/blob/262a8940dc49e695727c1d45342cc8dfc6af64a9/docs/apis/experimental.md#L186-L205). [Recorder tracker #4165](https://github.com/mesa/mesa/issues/4165) covers related defects. |

The complete validation also confirmed deterministic segmented runs, isolated copies of nonspatial LabFlow models, exact paired scenario results in sequential and process-pool modes, and recovered DiskStore results without duplicate IDs after an injected interruption. Those checks exercised the documented run control and scenario contracts on both builds.

## 3. Questions requiring further investigation

- **Prevalence of fractional ties.** The two-sample case proves the effect on one dispatch decision. The 30 paired dynamic shifts use a binary-exact time grid and do not estimate how often rounding changes batches in workloads with decimal input clocks. A prevalence study would need defined clock resolutions, workload distributions, and scientifically relevant cutoffs.
- **Hard interruption during persistence.** Recovery was demonstrated after an injected interruption at a run boundary. This leaves process termination during a write, power loss, and filesystem durability outside the measured evidence. [Scenario runner tracker #3768](https://github.com/mesa/mesa/issues/3768)
- **Recorder and copy boundaries.** The retention probe covers Python heap allocations and live objects, and copy checks cover nonspatial models. Native memory, models with spatial state, and copies of models with live file recorders need distinct probes. [Copy tracker #4023](https://github.com/mesa/mesa/issues/4023), [recorder tracker #4165](https://github.com/mesa/mesa/issues/4165)
- **Benchmark attribution.** End-to-end measurements include worker startup, simulation, DiskStore, readback, and export. The wheel's per-run reads and main's bulk Arrow reads complicate attributing the difference to any one component. The matrix uses two baseline policies and four pool workers on one machine.

## 4. LabFlow-specific defects and corrections

- The stable LabFlow callback accepted `(model)` and raised `TypeError` when pinned Mesa main passed `(model, time)`. The optional time argument supports both builds, and the complete arrival traces and all 30 baseline exports matched the bundled reference. [Mesa PR #5292](https://github.com/mesa/mesa/pull/5292), [LabFlow feedback #5407](https://github.com/mesa/mesa/discussions/5407)
- In the first Scenario runner integration, LabFlow included `policy_name` in both the stored output and scenario metadata, which conflicted when main combined the tables. Policy metadata now comes from the saved design, and the output contains the run metrics and arrival stream. Both builds exported identical results after the correction. [Scenario validation](mesa-validation.md#phase-4--scenario-execution)
- The former timeout generation token was redundant bookkeeping. A regression with overlapping deadlines and repeated cancellation passed before and after LabFlow switched to using the native cancellation handle alone. No stale callback executed in that regression. [Scheduling changes](mesa-validation.md#scheduling-changes)

## 5. Feature proposals requiring maintainer approval

- **Public opt-out of the default step.** Both validated constructors schedule a default step, including models that only use events. LabFlow retains a single `_default_schedule.cancel()` call. The design decision is how an event-only model opts out while preserving existing periodic models' behavior. [Lifecycle discussion #4977](https://github.com/mesa/mesa/discussions/4977), [roadmap #3132](https://github.com/mesa/mesa/issues/3132)
- **Detach recorded results from a finished model.** LabFlow measured the current ownership cost. An upstream change needs agreement about when to detach, whether `record_now()` and `dataset.state` remain usable, and how to close owned resources. Mesa already has this discussion. [Recorder cleanup #5408](https://github.com/mesa/mesa/issues/5408), [recorder API work #5414](https://github.com/mesa/mesa/pull/5414)

## Focused review material for #4145

The [Mesa-only script](../examples/reproduce_fractional_timeout.py) uses two one-off scheduling paths. An arrival at `0.7` creates a low-priority deadline `after=0.1`. A second, higher-priority arrival is scheduled `at=0.8`. The decimal workload treats the events as simultaneous and expects arrival priority to decide the order. The exact-float control schedules the arrival at `0.7 + 0.1` and exercises the already-supported equal-time priority rule. The full [LabFlow case](mesa-validation.md#timeout-and-arrival-at-the-same-decimal-time) shows the batch-composition and waiting-time impact.

```bash
python examples/reproduce_fractional_timeout.py
python -m pytest -q examples/test_fractional_timeout_contract.py
python -m pytest -q tests/test_fractional_scheduling.py
```

The [proposed acceptance test](../examples/test_fractional_timeout_contract.py) asserts callback order independently of the choice of upstream time representation. On both tested builds its decimal case fails and its exact-float control passes. The file sits outside the default `tests/` suite so it can be run explicitly during review. The characterization tests in `tests/` pass on both builds by checking the observed traces and outcomes.

The issue thread records clarkf19's plan to build on AshNicolus's experiments and quaquel's request to defer a PR while the related scheduling design is settled. The local material is suitable for testing a coordinated candidate or discussing this one workload with the existing contributors. Mesa asks contributors to explain their motivation and design trade-offs in their own words, verify the result, and disclose AI use in any future contribution. [Mesa #4145](https://github.com/mesa/mesa/issues/4145), [Mesa contributor guidance](https://github.com/mesa/mesa/blob/main/CONTRIBUTING.md#using-ai-tools)

Codex assisted with reviewing upstream sources, implementing LabFlow changes, authoring tests and the reproduction, executing and checking measurements, and drafting documentation. The review artifacts are local and contain no Mesa patch.
