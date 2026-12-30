"""Core continuous-time discrete-event model for LabFlow.

Demonstrates Mesa 4.0's event scheduling APIs (``schedule_event``,
``schedule_recurring``, ``run_until``, ``run_for``, ``model.time``,
``model.rng``, ``Event.cancel``, and ``mesa.experimental.scenarios.Scenario``)
without polling or per-tick stepping.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass
from typing import Any

import numpy as np
from mesa import Model
from mesa.experimental.scenarios import Scenario
from mesa.time import Event, Priority, Schedule

from labflow.agents import Analyzer, Sample, SampleState


class EventPriority:
    """Deterministic tie-breaking priorities for simultaneous events.

    Lower integer values run first in Mesa's ``EventList`` heap:

    1. ``COMPLETION`` (``Priority.HIGH = 1``): Completed batches free analyzers
       before new arrivals or timeouts at the same instant are evaluated.
    2. ``ARRIVAL`` (``Priority.DEFAULT = 5``): Simultaneous arrivals join the
       FIFO queue (potentially completing a full batch and canceling a pending
       timeout) before partial-batch timeouts fire.
    3. ``TIMEOUT`` (``Priority.LOW = 10``): Partial-batch timeouts fire only
       after completions and arrivals at the same timestamp have settled.
    """

    COMPLETION = Priority.HIGH
    ARRIVAL = Priority.DEFAULT
    TIMEOUT = Priority.LOW


@dataclass(frozen=True, slots=True)
class BatchRecord:
    """Immutable record of a started (and possibly completed) analyzer batch."""

    batch_id: int
    analyzer_id: int
    analyzer_label: str
    sample_ids: tuple[int, ...]
    capacity: int
    start_time: float
    trigger: str  # "full_batch" or "timeout"
    completion_time: float | None = None

    @property
    def size(self) -> int:
        """Number of samples processed in this batch."""
        return len(self.sample_ids)

    @property
    def fill_rate(self) -> float:
        """Fraction of batch capacity used."""
        return self.size / self.capacity


@dataclass(frozen=True, slots=True)
class TimelinePoint:
    """Event-driven snapshot recorded whenever queue or analyzer state changes."""

    time: float
    queue_length: int
    processing_samples: int
    busy_analyzers: int
    completed_samples: int
    total_arrivals: int


class LabFlowScenario(Scenario):
    """Validated parameter bundle for a LabFlow simulation run.

    Note:
        ``Scenario`` lives in ``mesa.experimental.scenarios`` in Mesa
        ``4.0.0a4.dev`` and its API may evolve across Mesa pre-releases.

    Attributes:
        arrival_rate: Mean Poisson arrival rate in samples per minute.
            Must be positive and finite (unless ``arrival_times`` is given).
        n_analyzers: Number of parallel laboratory analyzers (>= 1).
        batch_capacity: Maximum samples processed per analyzer batch (>= 1).
        processing_duration: Time (minutes) required to process one batch (> 0).
        max_batching_delay: Maximum minutes the oldest waiting sample waits
            for a full batch before triggering a partial batch (>= 0).
        simulation_duration: Simulated working horizon in minutes (> 0).
            Default is 480.0 minutes (8 hours).
        arrival_times: Optional deterministic sequence of absolute arrival
            timestamps (minutes) replacing the stochastic Poisson process.
            Useful for verification and hand-calculated test schedules.
        policy_name: Optional human-readable label for experiment reporting.
    """

    arrival_rate: float = 0.20
    n_analyzers: int = 2
    batch_capacity: int = 4
    processing_duration: float = 20.0
    max_batching_delay: float = 30.0
    simulation_duration: float = 480.0
    arrival_times: tuple[float, ...] | None = None
    policy_name: str = "default"

    def __post_init__(self) -> None:
        """Validate all scenario parameters using standard built-in exceptions."""
        _check_positive_int(self.n_analyzers, "n_analyzers")
        _check_positive_int(self.batch_capacity, "batch_capacity")
        _check_positive_finite(self.processing_duration, "processing_duration")
        _check_non_negative_finite(self.max_batching_delay, "max_batching_delay")
        _check_positive_finite(self.simulation_duration, "simulation_duration")

        if self.arrival_times is None:
            _check_positive_finite(self.arrival_rate, "arrival_rate")
        else:
            if self.arrival_rate is not None and not (
                not isinstance(self.arrival_rate, bool)
                and isinstance(self.arrival_rate, (int, float))
                and math.isfinite(self.arrival_rate)
                and self.arrival_rate >= 0.0
            ):
                raise ValueError(
                    f"arrival_rate must be a non-negative finite number, "
                    f"got {self.arrival_rate!r}."
                )
            prev = -1.0
            for idx, t in enumerate(self.arrival_times):
                if (
                    isinstance(t, bool)
                    or not isinstance(t, (int, float))
                    or not math.isfinite(t)
                    or t < 0.0
                ):
                    raise ValueError(
                        f"arrival_times[{idx}] must be a non-negative finite number, "
                        f"got {t!r}."
                    )
                if t < prev:
                    raise ValueError(
                        f"arrival_times must be non-decreasing; got {t} after {prev}."
                    )
                prev = float(t)


def _check_positive_int(value: Any, name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be an integer >= 1, got {value!r}.")


def _check_positive_finite(value: Any, name: str) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0.0
    ):
        raise ValueError(f"{name} must be a positive finite number, got {value!r}.")


def _check_non_negative_finite(value: Any, name: str) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < 0.0
    ):
        raise ValueError(f"{name} must be a non-negative finite number, got {value!r}.")


class LabFlowModel(Model):
    """Continuous-time laboratory sample batching simulation model.

    All state transitions occur exclusively through scheduled Mesa events:
    sample arrivals, batch timeout expirations, and batch completions.
    Mesa's default periodic ``step()`` schedule is explicitly canceled so no
    polling or per-tick checks occur.

    Unfinished samples at the simulation horizon remain in their true state
    (``WAITING`` in the FIFO queue or ``PROCESSING`` inside an analyzer).
    Utilization includes elapsed processing time on unfinished batches.
    Waiting-time statistics include started samples only (``WAITING`` samples
    are right-censored); turnaround-time statistics include completed samples
    only (both ``WAITING`` and ``PROCESSING`` samples are right-censored).
    """

    def __init__(
        self,
        scenario: LabFlowScenario | None = None,
        rng: int | np.random.Generator | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the model, analyzers, FIFO queue, and arrival schedule.

        Args:
            scenario: Optional ``LabFlowScenario`` instance. If omitted, one is
                constructed from ``rng`` and ``kwargs``.
            rng: Optional random seed or NumPy generator (only used when
                ``scenario`` is None).
            **kwargs: Scenario parameter overrides (only used when
                ``scenario`` is None).
        """
        if scenario is None:
            scenario = LabFlowScenario(rng=rng, **kwargs)
        elif rng is not None or kwargs:
            raise ValueError(
                "Pass either a LabFlowScenario instance or rng/kwargs, not both."
            )

        super().__init__(scenario=scenario)

        # Pure discrete-event simulation: disable Mesa's default 1-unit step().
        self._default_schedule.cancel()

        # Core state structures.
        self.queue: deque[Sample] = deque()
        self.all_samples: list[Sample] = []
        self.completed_samples: list[Sample] = []
        self.batch_records: dict[int, BatchRecord] = {}
        self.event_log: list[tuple[float, str, str]] = []
        self._next_batch_id: int = 1

        # Timeout event management (cancellation + generation token guard).
        self._timeout_event: Event | None = None
        self._timeout_token: int = 0
        self._timeout_head_id: int | None = None
        self.canceled_timeout_count: int = 0
        self.stale_timeout_ignored_count: int = 0

        # Track peak queue length and exact event-driven timeline.
        self.max_queue_length: int = 0
        self.timeline: list[TimelinePoint] = []

        # Create parallel analyzer agents in deterministic order.
        self.analyzers: list[Analyzer] = [
            Analyzer(
                self,
                label=f"A{idx}",
                batch_capacity=self.scenario.batch_capacity,
                processing_duration=self.scenario.processing_duration,
            )
            for idx in range(1, self.scenario.n_analyzers + 1)
        ]

        # Record initial state at t = 0.0.
        self._record_timeline()

        # Schedule arrivals within [0, simulation_duration].
        if self.scenario.arrival_times is not None:
            for arrival_time in self.scenario.arrival_times:
                if arrival_time <= self.scenario.simulation_duration:
                    self.schedule_event(
                        self._handle_arrival,
                        at=float(arrival_time),
                        priority=EventPriority.ARRIVAL,
                    )
        else:
            self.schedule_recurring(
                self._handle_arrival,
                Schedule(
                    interval=self._next_interarrival,
                    end=self.scenario.simulation_duration,
                ),
                priority=EventPriority.ARRIVAL,
            )

    def _next_interarrival(self, model: LabFlowModel) -> float:
        """Draw the next exponential inter-arrival time from ``model.rng``."""
        return float(model.rng.exponential(1.0 / model.scenario.arrival_rate))

    def _handle_arrival(self) -> None:
        """Create a new waiting sample, enqueue it in FIFO order, and dispatch."""
        sample = Sample(self)
        self.all_samples.append(sample)
        self.queue.append(sample)
        if len(self.queue) > self.max_queue_length:
            self.max_queue_length = len(self.queue)

        self.event_log.append((float(self.time), "arrival", f"S{sample.unique_id}"))
        self._try_dispatch()
        self._record_timeline()

    def _on_batch_completed(
        self,
        *,
        analyzer: Analyzer,
        batch_id: int | None,
        samples: list[Sample],
        start_time: float,
        completion_time: float,
    ) -> None:
        """Record completed samples and trigger any eligible follow-on batch."""
        self.completed_samples.extend(samples)
        if batch_id is not None and batch_id in self.batch_records:
            prev = self.batch_records[batch_id]
            self.batch_records[batch_id] = BatchRecord(
                batch_id=prev.batch_id,
                analyzer_id=prev.analyzer_id,
                analyzer_label=prev.analyzer_label,
                sample_ids=prev.sample_ids,
                capacity=prev.capacity,
                start_time=prev.start_time,
                trigger=prev.trigger,
                completion_time=completion_time,
            )
        self.event_log.append(
            (
                completion_time,
                "completion",
                f"{analyzer.label}:B{batch_id}({len(samples)})",
            )
        )
        self._try_dispatch()
        self._record_timeline()

    def _find_idle_analyzer(self) -> Analyzer | None:
        """Return the idle analyzer with the lowest unique_id, or None."""
        for analyzer in self.analyzers:
            if analyzer.is_idle:
                return analyzer
        return None

    def _cancel_timeout(self) -> None:
        """Cancel any active batch timeout event and invalidate its token."""
        if self._timeout_event is not None:
            if not self._timeout_event.CANCELED:
                self._timeout_event.cancel()
                self.canceled_timeout_count += 1
            self._timeout_event = None
            self._timeout_head_id = None
        self._timeout_token += 1

    def _ensure_timeout_for_head(self) -> None:
        """Ensure a single active timeout event exists for the oldest waiter.

        If an analyzer is busy, the timeout is still scheduled only when an
        analyzer is idle OR when an analyzer becomes idle later (via
        ``_try_dispatch``), keeping the event queue free of redundant wakeups.
        """
        if not self.queue:
            self._cancel_timeout()
            return

        if self._find_idle_analyzer() is None:
            # No analyzer can start a partial batch right now. When one frees
            # up, _try_dispatch() will schedule an immediate LOW-priority check
            # if the head sample has reached or passed max_batching_delay.
            self._cancel_timeout()
            return

        head = self.queue[0]
        due_time = max(
            float(self.time),
            head.arrival_time + float(self.scenario.max_batching_delay),
        )

        # Keep existing timeout if it already matches the current head and time.
        if (
            self._timeout_event is not None
            and not self._timeout_event.CANCELED
            and self._timeout_head_id == head.unique_id
            and self._timeout_event.time == due_time
        ):
            return

        self._cancel_timeout()
        token = self._timeout_token
        self._timeout_head_id = head.unique_id
        self._timeout_event = self.schedule_event(
            self._handle_batch_timeout,
            at=due_time,
            priority=EventPriority.TIMEOUT,
            function_args=[token, head.unique_id],
        )

    def _dispatch_batch(self, analyzer: Analyzer, *, trigger: str) -> None:
        """Pop up to ``batch_capacity`` FIFO samples and start the analyzer."""
        count = min(self.scenario.batch_capacity, len(self.queue))
        batch_samples = [self.queue.popleft() for _ in range(count)]
        batch_id = self._next_batch_id
        self._next_batch_id += 1

        record = BatchRecord(
            batch_id=batch_id,
            analyzer_id=analyzer.unique_id,
            analyzer_label=analyzer.label,
            sample_ids=tuple(s.unique_id for s in batch_samples),
            capacity=analyzer.batch_capacity,
            start_time=float(self.time),
            trigger=trigger,
        )
        self.batch_records[batch_id] = record
        analyzer.start_batch(batch_samples, batch_id)
        self.event_log.append(
            (
                float(self.time),
                f"start_{trigger}",
                f"{analyzer.label}:B{batch_id}({len(batch_samples)})",
            )
        )

    def _try_dispatch(self) -> None:
        """Dispatch full batches immediately and maintain head timeout event."""
        capacity = self.scenario.batch_capacity
        while len(self.queue) >= capacity:
            analyzer = self._find_idle_analyzer()
            if analyzer is None:
                break
            self._cancel_timeout()
            self._dispatch_batch(analyzer, trigger="full_batch")

        self._ensure_timeout_for_head()

    def _handle_batch_timeout(self, token: int, expected_head_id: int) -> None:
        """Start a partial batch when the oldest waiting sample times out.

        Guards against stale timeouts using both native cancellation and a
        monotonic generation token.
        """
        if token != self._timeout_token:
            self.stale_timeout_ignored_count += 1
            return

        # Consume the active timeout handle.
        self._timeout_event = None
        self._timeout_head_id = None
        self._timeout_token += 1

        if not self.queue or self.queue[0].unique_id != expected_head_id:
            self.stale_timeout_ignored_count += 1
            self._ensure_timeout_for_head()
            return

        analyzer = self._find_idle_analyzer()
        if analyzer is None:
            return

        head = self.queue[0]
        if self.time + 1e-12 < head.arrival_time + self.scenario.max_batching_delay:
            self._ensure_timeout_for_head()
            return

        trigger = (
            "full_batch"
            if len(self.queue) >= self.scenario.batch_capacity
            else "timeout"
        )
        self._dispatch_batch(analyzer, trigger=trigger)
        self._try_dispatch()
        self._record_timeline()

    def _record_timeline(self) -> None:
        """Append or coalesce the exact state snapshot at ``self.time``."""
        now = float(self.time)
        processing = sum(len(a.current_batch) for a in self.analyzers)
        busy = sum(0 if a.is_idle else 1 for a in self.analyzers)
        point = TimelinePoint(
            time=now,
            queue_length=len(self.queue),
            processing_samples=processing,
            busy_analyzers=busy,
            completed_samples=len(self.completed_samples),
            total_arrivals=len(self.all_samples),
        )
        if self.timeline and self.timeline[-1].time == now:
            self.timeline[-1] = point
        else:
            self.timeline.append(point)

    def run_horizon(self) -> None:
        """Advance the simulation to ``scenario.simulation_duration``."""
        self.run_until(self.scenario.simulation_duration)

    # --- Conservation & Summary Metrics ---

    @property
    def total_arrivals(self) -> int:
        """Total number of samples that arrived up to ``model.time``."""
        return len(self.all_samples)

    @property
    def total_completed(self) -> int:
        """Total number of samples completed up to ``model.time``."""
        return len(self.completed_samples)

    @property
    def waiting_count(self) -> int:
        """Number of samples currently waiting in the FIFO queue."""
        return len(self.queue)

    @property
    def processing_count(self) -> int:
        """Number of samples currently being processed inside analyzers."""
        return sum(len(a.current_batch) for a in self.analyzers)

    @property
    def is_conserved(self) -> bool:
        """True iff arrivals == waiting + processing + completed."""
        return self.total_arrivals == (
            self.waiting_count + self.processing_count + self.total_completed
        )

    @property
    def mean_wait_time(self) -> float | None:
        """Mean wait time (minutes) across all samples that started processing."""
        waits = [
            s.wait_time
            for s in self.all_samples
            if s.start_time is not None and s.wait_time is not None
        ]
        return float(np.mean(waits)) if waits else None

    @property
    def median_wait_time(self) -> float | None:
        """Median wait time (minutes) across all samples that started processing."""
        waits = [
            s.wait_time
            for s in self.all_samples
            if s.start_time is not None and s.wait_time is not None
        ]
        return float(np.median(waits)) if waits else None

    @property
    def mean_turnaround_time(self) -> float | None:
        """Mean turnaround time (minutes) across completed samples only."""
        tats = [
            s.turnaround_time
            for s in self.completed_samples
            if s.turnaround_time is not None
        ]
        return float(np.mean(tats)) if tats else None

    @property
    def p95_turnaround_time(self) -> float | None:
        """95th-percentile turnaround time (minutes) across completed samples only."""
        tats = [
            s.turnaround_time
            for s in self.completed_samples
            if s.turnaround_time is not None
        ]
        return float(np.percentile(tats, 95)) if tats else None

    @property
    def analyzer_utilization(self) -> float:
        """Aggregate utilization across analyzers, including unfinished batches."""
        if self.time == 0.0:
            return 0.0
        total_busy = sum(a.busy_time for a in self.analyzers)
        return total_busy / (self.scenario.n_analyzers * self.time)

    @property
    def batch_fill_rate(self) -> float | None:
        """Mean fraction of batch capacity filled across all started batches."""
        if not self.batch_records:
            return None
        return float(np.mean([b.fill_rate for b in self.batch_records.values()]))

    @property
    def throughput_per_hour(self) -> float:
        """Completed samples per simulated hour elapsed."""
        if self.time == 0.0:
            return 0.0
        return self.total_completed / (self.time / 60.0)

    def get_metrics(self) -> dict[str, Any]:
        """Return a JSON-serializable summary of simulation metrics."""
        completed_batches = sum(
            1 for b in self.batch_records.values() if b.completion_time is not None
        )
        full_batches = sum(
            1 for b in self.batch_records.values() if b.trigger == "full_batch"
        )
        timeout_batches = sum(
            1 for b in self.batch_records.values() if b.trigger == "timeout"
        )
        waiting_state = sum(
            1 for s in self.all_samples if s.state is SampleState.WAITING
        )
        processing_state = sum(
            1 for s in self.all_samples if s.state is SampleState.PROCESSING
        )
        completed_state = sum(
            1 for s in self.all_samples if s.state is SampleState.COMPLETED
        )

        return {
            "policy_name": self.scenario.policy_name,
            "simulation_time_min": float(self.time),
            "total_arrivals": self.total_arrivals,
            "total_completed": self.total_completed,
            "waiting_count": self.waiting_count,
            "processing_count": self.processing_count,
            "conservation_ok": (
                self.is_conserved
                and waiting_state == self.waiting_count
                and processing_state == self.processing_count
                and completed_state == self.total_completed
            ),
            "samples_started": self.total_completed + self.processing_count,
            "mean_wait_time_min": self.mean_wait_time,
            "median_wait_time_min": self.median_wait_time,
            "mean_turnaround_time_min": self.mean_turnaround_time,
            "p95_turnaround_time_min": self.p95_turnaround_time,
            "analyzer_utilization": self.analyzer_utilization,
            "batch_fill_rate": self.batch_fill_rate,
            "batches_started": len(self.batch_records),
            "batches_completed": completed_batches,
            "full_batches_started": full_batches,
            "timeout_batches_started": timeout_batches,
            "max_queue_length": self.max_queue_length,
            "throughput_per_hour": self.throughput_per_hour,
            "canceled_timeout_count": self.canceled_timeout_count,
            "stale_timeout_ignored_count": self.stale_timeout_ignored_count,
        }


if __name__ == "__main__":
    model = LabFlowModel(rng=42)
    model.run_horizon()
    metrics = model.get_metrics()
    print("LabFlow default run (8 hours, seed=42)")
    for key, value in metrics.items():
        if isinstance(value, float):
            print(f"  {key:<28}: {value:.4f}")
        else:
            print(f"  {key:<28}: {value}")
