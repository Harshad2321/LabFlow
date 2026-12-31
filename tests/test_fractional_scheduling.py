"""Characterize Mesa #4145 on the two builds in docs/mesa-validation.md."""

import pytest
from mesa import Model
from mesa.time import Schedule

from labflow.model import LabFlowModel


def test_fractional_timeout_precedes_decimal_tie() -> None:
    model = LabFlowModel(
        rng=42,
        n_analyzers=1,
        batch_capacity=2,
        arrival_times=(0.7, 0.8),
        max_batching_delay=0.1,
        processing_duration=0.2,
        simulation_duration=2.0,
    )
    model.run_horizon()

    assert [(time, kind) for time, kind, _ in model.event_log] == [
        (0.7, "arrival"),
        (0.7999999999999999, "start_timeout"),
        (0.8, "arrival"),
        (1.0, "completion"),
        (1.0, "start_timeout"),
        (1.2, "completion"),
    ]
    first, second = model.all_samples
    assert [batch.sample_ids for batch in model.batch_records.values()] == [
        (first.unique_id,),
        (second.unique_id,),
    ]
    assert model.mean_wait_time == pytest.approx(0.15)
    assert model.p95_turnaround_time == pytest.approx(0.395)
    assert model.batch_fill_rate == 0.5
    assert model.analyzer_utilization == pytest.approx(0.2)
    assert model.total_completed == 2
    assert model.is_conserved


@pytest.mark.parametrize(
    ("arrivals", "delay", "duration", "horizon", "units_per_minute"),
    [((0.7, 0.7 + 0.1), 0.1, 0.2, 2.0, 1), ((7, 8), 1, 2, 20, 10)],
    ids=["equal-floats", "integer-tenths"],
)
def test_equal_timestamps_use_arrival_priority(
    arrivals: tuple[float, float],
    delay: float,
    duration: float,
    horizon: float,
    units_per_minute: int,
) -> None:
    model = LabFlowModel(
        rng=42,
        n_analyzers=1,
        batch_capacity=2,
        arrival_times=arrivals,
        max_batching_delay=delay,
        processing_duration=duration,
        simulation_duration=horizon,
    )
    model.run_horizon()

    assert [
        (time, kind) for time, kind, _ in model.event_log if time == arrivals[1]
    ] == [
        (arrivals[1], "arrival"),
        (arrivals[1], "start_full_batch"),
    ]
    (batch,) = model.batch_records.values()
    assert batch.sample_ids == tuple(sample.unique_id for sample in model.all_samples)
    assert batch.completion_time == units_per_minute
    assert model.canceled_timeout_count == 1
    assert model.mean_wait_time == pytest.approx(0.05 * units_per_minute)
    assert model.p95_turnaround_time == pytest.approx(0.295 * units_per_minute)
    assert model.batch_fill_rate == 1.0
    assert model.analyzer_utilization == pytest.approx(0.1)
    assert model.total_completed == 2
    assert model.is_conserved


def test_decimal_horizon_excludes_completion_until_continuation() -> None:
    model = LabFlowModel(
        rng=42,
        n_analyzers=1,
        batch_capacity=1,
        arrival_times=(0.1,),
        processing_duration=0.2,
        simulation_duration=0.3,
    )
    model.run_horizon()
    assert model.time == 0.3
    assert model.total_completed == 0
    assert model.processing_count == 1
    assert model.p95_turnaround_time is None
    assert model.is_conserved

    model.run_until(0.30000000000000004)
    assert model.batch_records[1].completion_time == 0.30000000000000004
    assert model.total_completed == 1
    assert model.processing_count == 0
    assert model.is_conserved


def test_integer_horizon_includes_completion_at_boundary() -> None:
    model = LabFlowModel(
        rng=42,
        n_analyzers=1,
        batch_capacity=1,
        arrival_times=(1,),
        processing_duration=2,
        simulation_duration=3,
    )
    model.run_horizon()
    assert model.time == model.batch_records[1].completion_time == 3
    assert model.total_completed == 1
    assert model.processing_count == 0
    assert model.p95_turnaround_time == 2
    assert model.is_conserved


@pytest.mark.parametrize(
    ("interval", "horizon", "third_tick", "last_tick"),
    [(0.1, 100.0, 0.30000000000000004, 99.9999999999986), (1, 1000, 3, 1000)],
    ids=["fractional", "integer-tenths"],
)
def test_fixed_interval_drift_over_one_thousand_ticks(
    interval: float, horizon: float, third_tick: float, last_tick: float
) -> None:
    model = Model(rng=42)
    times = []

    def tick() -> None:
        times.append(model.time)

    model.schedule_recurring(tick, Schedule(interval=interval, count=1000))
    model.run_until(horizon)
    assert len(times) == 1000
    assert times[2] == third_tick
    assert times[-1] == last_tick


@pytest.mark.parametrize("stop_at_schedule_end", [True, False], ids=["end", "horizon"])
def test_fractional_recurring_boundary_distinguishes_end_from_horizon(
    stop_at_schedule_end: bool,
) -> None:
    model = Model(rng=42)
    times = []

    def tick() -> None:
        times.append(model.time)

    end = 0.3 if stop_at_schedule_end else None
    generator = model.schedule_recurring(tick, Schedule(interval=0.1, end=end))
    model.run_until(0.3)
    assert times == [0.1, 0.2]
    assert generator.next_scheduled_time == (
        None if stop_at_schedule_end else 0.1 + 0.2
    )

    model.run_until(0.1 + 0.2)
    assert times == ([0.1, 0.2] if stop_at_schedule_end else [0.1, 0.2, 0.1 + 0.2])
