"""Event-driven laboratory with paired arrivals and analyzer outages."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from enum import StrEnum
from math import inf
from typing import Any

import numpy as np
from mesa.time import Event, Priority

from labflow.agents import Analyzer, SampleState
from labflow.model import EventPriority, LabFlowModel

TICKS_PER_MINUTE = 64
ARRIVAL_PROFILE = (
    (0, 90, 0.18),
    (90, 210, 0.52),
    (210, 330, 0.25),
    (330, 420, 0.46),
    (420, 480, 0.18),
)
MAINTENANCE_WINDOWS = ((170, 190), (335, 355))
EMERGENCY_PROBABILITY = 0.12
MEAN_UPTIME_MIN = 135.0
REPAIR_RANGE_MIN = (8, 25)


class DispatchPolicy(StrEnum):
    FIFO = "fifo"
    FIXED = "fixed_timeout"
    PRIORITY = "priority_aware"
    ADAPTIVE = "adaptive"
    AVAILABILITY = "availability_aware"


@dataclass(frozen=True, slots=True)
class Arrival:
    time: float
    emergency: bool = False


@dataclass(frozen=True, slots=True)
class Outage:
    start: float
    end: float
    planned: bool = False


@dataclass(frozen=True, slots=True)
class Workload:
    """Exogenous inputs in chronological order, with one outage list per analyzer."""

    horizon: float
    arrivals: tuple[Arrival, ...]
    outages: tuple[tuple[Outage, ...], ...]


def generate_workload(seed: int) -> Workload:
    """Generate one shift from independent arrival, priority and outage streams."""
    arrival_seed, priority_seed, *outage_seeds = np.random.SeedSequence(seed).spawn(
        2 + len(MAINTENANCE_WINDOWS)
    )
    arrival_rng = np.random.default_rng(arrival_seed)
    priority_rng = np.random.default_rng(priority_seed)
    arrivals = []
    for start, end, rate in ARRIVAL_PROFILE:
        count = arrival_rng.poisson((end - start) * rate)
        # Poisson counts and uniform conditional arrival times within each block.
        ticks = np.sort(
            arrival_rng.integers(
                start * TICKS_PER_MINUTE, end * TICKS_PER_MINUTE, count
            )
        )
        emergencies = priority_rng.random(count) < EMERGENCY_PROBABILITY
        arrivals.extend(
            Arrival(int(tick) / TICKS_PER_MINUTE, bool(emergency))
            for tick, emergency in zip(ticks, emergencies, strict=True)
        )

    horizon = ARRIVAL_PROFILE[-1][1]
    outages = []
    for window, outage_seed in zip(MAINTENANCE_WINDOWS, outage_seeds, strict=True):
        rng = np.random.default_rng(outage_seed)
        windows = [Outage(*window, planned=True)]
        repaired_at = 0.0
        while True:
            uptime_ticks = max(
                1, round(rng.exponential(MEAN_UPTIME_MIN) * TICKS_PER_MINUTE)
            )
            failure_at = repaired_at + uptime_ticks / TICKS_PER_MINUTE
            if failure_at >= horizon:
                break
            repaired_at = failure_at + int(
                rng.integers(REPAIR_RANGE_MIN[0], REPAIR_RANGE_MIN[1] + 1)
            )
            windows.append(Outage(failure_at, repaired_at))
        outages.append(tuple(sorted(windows, key=lambda window: window.start)))
    return Workload(horizon, tuple(arrivals), tuple(outages))


class DynamicAnalyzer(Analyzer):
    """Hold a loaded batch during outages and resume its remaining work."""

    def __init__(self, model: LabFlowModel, **kwargs: Any) -> None:
        super().__init__(model, **kwargs)
        self.outages_active = 0
        self._pause: tuple[float, float] | None = None  # start and remaining work
        self._paused_minutes = 0.0
        self._completion_event: Event | None = None

    @property
    def available(self) -> bool:
        return self.is_idle and self.outages_active == 0

    @property
    def busy_time(self) -> float:
        if self.is_idle:
            return self.completed_busy_time
        ongoing_pause = 0.0 if self._pause is None else self.model.time - self._pause[0]
        return super().busy_time - (self._paused_minutes + ongoing_pause)

    def _schedule_completion(self, delay: float) -> Event:
        self._completion_event = super()._schedule_completion(delay)
        return self._completion_event

    def _complete_batch(self) -> None:
        self._completion_event = None
        super()._complete_batch()
        self._paused_minutes = 0.0

    def change_availability(self, delta: int) -> None:
        self.outages_active += delta
        if delta == 1 and self._completion_event is not None:
            now = self.model.time
            self._pause = (now, self._completion_event.time - now)
            self._completion_event.cancel()
            self._completion_event = None
        elif self.outages_active == 0 and self._pause is not None:
            paused_at, remaining = self._pause
            self._paused_minutes += self.model.time - paused_at
            self._pause = None
            self._schedule_completion(remaining)


class DynamicLabModel(LabFlowModel):
    """Run a dispatch policy on one immutable, pre-generated shift workload."""

    analyzers: list[DynamicAnalyzer]

    def __init__(
        self,
        workload: Workload,
        policy: DispatchPolicy,
        *,
        batch_capacity: int = 4,
        processing_duration: float = 18,
        max_batching_delay: float = 12,
    ) -> None:
        self.workload = workload
        self.policy = DispatchPolicy(policy)
        self.emergency_ids: set[int] = set()
        super().__init__(
            rng=0,
            n_analyzers=len(workload.outages),
            batch_capacity=batch_capacity,
            processing_duration=processing_duration,
            max_batching_delay=max_batching_delay,
            simulation_duration=workload.horizon,
            arrival_times=tuple(arrival.time for arrival in workload.arrivals),
            policy_name=self.policy.value,
        )
        self._planned_starts = {
            analyzer.unique_id: tuple(
                outage.start for outage in outages if outage.planned
            )
            for analyzer, outages in zip(self.analyzers, workload.outages, strict=True)
        }
        for analyzer, outages in zip(self.analyzers, workload.outages, strict=True):
            for outage in outages:
                if not 0 <= outage.start < outage.end < inf:
                    raise ValueError(f"Invalid outage interval {outage}")
                self.schedule_event(
                    self._change_availability,
                    at=outage.start,
                    priority=Priority.DEFAULT,
                    function_args=[analyzer, 1],
                )
                self.schedule_event(
                    self._change_availability,
                    at=outage.end,
                    priority=Priority.DEFAULT,
                    function_args=[analyzer, -1],
                )

    def _make_analyzer(self, label: str) -> DynamicAnalyzer:
        return DynamicAnalyzer(
            self,
            label=label,
            batch_capacity=self.scenario.batch_capacity,
            processing_duration=self.scenario.processing_duration,
        )

    def _handle_arrival(self) -> None:
        arrival = self.workload.arrivals[len(self.all_samples)]
        super()._handle_arrival()
        if arrival.emergency:
            self.emergency_ids.add(self.all_samples[-1].unique_id)

    def _change_availability(self, analyzer: DynamicAnalyzer, delta: int) -> None:
        analyzer.change_availability(delta)
        self._try_dispatch()

    def _find_idle_analyzer(self) -> DynamicAnalyzer | None:
        available = [analyzer for analyzer in self.analyzers if analyzer.available]
        if self.policy == DispatchPolicy.AVAILABILITY:
            return max(available, key=self._next_maintenance, default=None)
        return next(iter(available), None)

    def _next_maintenance(self, analyzer: Analyzer) -> float:
        return min(
            (
                start
                for start in self._planned_starts[analyzer.unique_id]
                if start > self.time
            ),
            default=inf,
        )

    def _schedule_dispatch(self, at: float) -> None:
        if self._timeout_event is not None and self._timeout_event.time == at:
            return
        self._cancel_timeout()
        self._timeout_event = self.schedule_event(
            self._dispatch_ready, at=at, priority=EventPriority.TIMEOUT
        )

    def _try_dispatch(self) -> None:
        # Evaluate once after all availability changes, completions and arrivals at this time.
        if self.queue:
            self._schedule_dispatch(self.time)

    def _dispatch_ready(self) -> None:
        self._timeout_event = None
        capacity = self.scenario.batch_capacity
        while self.queue and (analyzer := self._find_idle_analyzer()) is not None:
            if self.policy == DispatchPolicy.PRIORITY:
                self.queue = deque(
                    sorted(
                        self.queue,
                        key=lambda sample: sample.unique_id not in self.emergency_ids,
                    )
                )
            delay = self.scenario.max_batching_delay
            if self.policy == DispatchPolicy.ADAPTIVE:
                delay /= len(self.queue)
            deadline = min(sample.arrival_time for sample in self.queue) + delay
            if len(self.queue) >= capacity:
                trigger = "full_batch"
            elif self.policy == DispatchPolicy.FIFO:
                trigger = "fifo"
            elif (
                self.policy == DispatchPolicy.PRIORITY
                and self.queue[0].unique_id in self.emergency_ids
            ):
                trigger = "emergency"
            elif deadline <= self.time:
                trigger = (
                    "adaptive" if self.policy == DispatchPolicy.ADAPTIVE else "timeout"
                )
            else:
                self._schedule_dispatch(deadline)
                break
            self._dispatch_batch(analyzer, trigger=trigger)
        self._record_timeline()

    def get_metrics(self) -> dict[str, Any]:
        metrics = super().get_metrics()
        emergency_samples = [
            sample
            for sample in self.all_samples
            if sample.unique_id in self.emergency_ids
        ]
        waits = [
            sample.wait_time
            for sample in emergency_samples
            if sample.wait_time is not None
        ]
        locations = (
            [(sample, SampleState.WAITING) for sample in self.queue]
            + [
                (sample, SampleState.PROCESSING)
                for analyzer in self.analyzers
                for sample in analyzer.current_batch
            ]
            + [(sample, SampleState.COMPLETED) for sample in self.completed_samples]
        )
        metrics.update(
            mean_emergency_wait_time_min=float(np.mean(waits)) if waits else None,
            emergency_arrivals=len(emergency_samples),
            emergency_started=len(waits),
            unfinished_samples=self.waiting_count + self.processing_count,
            conservation_ok=(
                metrics["conservation_ok"]
                and sorted(sample.unique_id for sample, _ in locations)
                == sorted(sample.unique_id for sample in self.all_samples)
                and all(sample.state is state for sample, state in locations)
            ),
        )
        return metrics
