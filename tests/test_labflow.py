"""Deterministic unit and integration tests for the LabFlow core model."""

from __future__ import annotations

from inspect import signature

import numpy as np
import pytest

from labflow import AnalyzerState, LabFlowModel, LabFlowScenario, SampleState


def test_empty_queue() -> None:
    """Zero arrivals leave all queues empty and undefined rates as None."""
    model = LabFlowModel(
        arrival_times=(),
        n_analyzers=2,
        batch_capacity=4,
        processing_duration=20.0,
        max_batching_delay=15.0,
        simulation_duration=120.0,
    )
    model.run_horizon()
    m = model.get_metrics()

    assert m["total_arrivals"] == 0
    assert m["total_completed"] == 0
    assert m["waiting_count"] == 0
    assert m["processing_count"] == 0
    assert m["conservation_ok"] is True
    assert m["mean_wait_time_min"] is None
    assert m["median_wait_time_min"] is None
    assert m["mean_turnaround_time_min"] is None
    assert m["p95_turnaround_time_min"] is None
    assert m["batch_fill_rate"] is None
    assert m["analyzer_utilization"] == 0.0
    assert m["max_queue_length"] == 0
    assert m["throughput_per_hour"] == 0.0
    assert all(a.status is AnalyzerState.IDLE for a in model.analyzers)


def test_single_sample_timeout() -> None:
    """A lone sample waits until max_batching_delay and completes normally."""
    model = LabFlowModel(
        arrival_times=(5.0,),
        n_analyzers=1,
        batch_capacity=4,
        processing_duration=15.0,
        max_batching_delay=20.0,
        simulation_duration=60.0,
    )
    model.run_horizon()

    assert model.total_arrivals == 1
    assert model.total_completed == 1
    sample = model.all_samples[0]
    assert sample.state is SampleState.COMPLETED
    assert sample.arrival_time == pytest.approx(5.0)
    assert sample.start_time == pytest.approx(25.0)
    assert sample.completion_time == pytest.approx(40.0)
    assert sample.wait_time == pytest.approx(20.0)
    assert sample.turnaround_time == pytest.approx(35.0)
    assert model.batch_records[1].trigger == "timeout"
    assert model.batch_fill_rate == pytest.approx(0.25)
    assert model.analyzer_utilization == pytest.approx(15.0 / 60.0)


def test_full_batch_processing_cancels_timeout() -> None:
    """Reaching batch_capacity dispatches immediately and cancels the timeout."""
    model = LabFlowModel(
        arrival_times=(1.0, 2.0, 3.0, 4.0),
        n_analyzers=1,
        batch_capacity=4,
        processing_duration=15.0,
        max_batching_delay=30.0,
        simulation_duration=60.0,
    )
    model.run_horizon()

    batch = model.batch_records[1]
    assert batch.trigger == "full_batch"
    assert batch.start_time == pytest.approx(4.0)
    assert batch.completion_time == pytest.approx(19.0)
    assert batch.fill_rate == pytest.approx(1.0)
    assert model.canceled_timeout_count >= 1
    assert model.total_completed == 4
    assert model.is_conserved


def test_partial_batch_triggered_by_timeout() -> None:
    """Fewer than batch_capacity samples dispatch when the oldest expires."""
    model = LabFlowModel(
        arrival_times=(2.0, 6.0),
        n_analyzers=1,
        batch_capacity=4,
        processing_duration=10.0,
        max_batching_delay=12.0,
        simulation_duration=40.0,
    )
    model.run_horizon()

    batch = model.batch_records[1]
    assert batch.trigger == "timeout"
    assert batch.size == 2
    assert batch.start_time == pytest.approx(14.0)
    assert batch.completion_time == pytest.approx(24.0)
    assert batch.fill_rate == pytest.approx(0.5)


def test_hand_calculated_schedule() -> None:
    """Match an exact hand-calculated trace including an unfinished batch."""
    model = LabFlowModel(
        arrival_times=(0.0, 4.0, 12.0, 30.0),
        n_analyzers=1,
        batch_capacity=2,
        processing_duration=10.0,
        max_batching_delay=15.0,
        simulation_duration=50.0,
    )
    model.run_horizon()

    batches = [model.batch_records[i] for i in (1, 2, 3)]
    assert [(b.start_time, b.completion_time, b.size, b.trigger) for b in batches] == [
        (4.0, 14.0, 2, "full_batch"),
        (27.0, 37.0, 1, "timeout"),
        (45.0, None, 1, "timeout"),
    ]

    s1, s2, s3, s4 = model.all_samples
    assert (s1.start_time, s1.completion_time, s1.state) == (
        4.0,
        14.0,
        SampleState.COMPLETED,
    )
    assert (s2.start_time, s2.completion_time, s2.state) == (
        4.0,
        14.0,
        SampleState.COMPLETED,
    )
    assert (s3.start_time, s3.completion_time, s3.state) == (
        27.0,
        37.0,
        SampleState.COMPLETED,
    )
    assert (s4.start_time, s4.completion_time, s4.state) == (
        45.0,
        None,
        SampleState.PROCESSING,
    )

    m = model.get_metrics()
    assert m["total_arrivals"] == 4
    assert m["total_completed"] == 3
    assert m["processing_count"] == 1
    assert m["waiting_count"] == 0
    assert m["conservation_ok"] is True
    assert m["analyzer_utilization"] == pytest.approx(25.0 / 50.0)
    assert m["mean_wait_time_min"] == pytest.approx(8.5)
    assert m["median_wait_time_min"] == pytest.approx(9.5)
    # Completed TATs: 14, 10, 25 (S4 excluded because unfinished)
    assert m["mean_turnaround_time_min"] == pytest.approx(49.0 / 3.0)
    assert m["batch_fill_rate"] == pytest.approx(2.0 / 3.0)
    assert m["max_queue_length"] == 2
    assert m["throughput_per_hour"] == pytest.approx(3.6)


def test_multiple_analyzers_parallel_execution() -> None:
    """Multiple idle analyzers accept concurrent batches deterministically."""
    model = LabFlowModel(
        arrival_times=(0.0, 0.0, 1.0, 1.0),
        n_analyzers=2,
        batch_capacity=2,
        processing_duration=20.0,
        max_batching_delay=15.0,
        simulation_duration=30.0,
    )
    model.run_horizon()

    b1, b2 = model.batch_records[1], model.batch_records[2]
    assert b1.analyzer_label == "A1"
    assert b2.analyzer_label == "A2"
    assert b1.start_time == pytest.approx(0.0)
    assert b1.completion_time == pytest.approx(20.0)
    assert b2.start_time == pytest.approx(1.0)
    assert b2.completion_time == pytest.approx(21.0)
    assert model.total_completed == 4
    assert model.analyzers[0].utilization == pytest.approx(20.0 / 30.0)
    assert model.analyzers[1].utilization == pytest.approx(20.0 / 30.0)


def test_fifo_ordering() -> None:
    """Samples enter batches strictly in FIFO arrival order."""
    model = LabFlowModel(rng=123, arrival_rate=0.4, n_analyzers=2, batch_capacity=3)
    model.run_horizon()

    dispatched_ids: list[int] = []
    for batch_id in sorted(model.batch_records):
        dispatched_ids.extend(model.batch_records[batch_id].sample_ids)

    expected_prefix = [s.unique_id for s in model.all_samples[: len(dispatched_ids)]]
    assert dispatched_ids == expected_prefix


def test_simultaneous_arrival_completion_and_timeout() -> None:
    """Arrival at the exact completion/timeout instant joins the full batch."""
    # Batch 1 fills at t=0 and finishes at t=20.
    # Samples 3, 4, 5 arrive at t=0 (queue=3, overdue at t=20 with delay=20).
    # Sample 6 arrives at t=20 simultaneously with B1 completion and timeout.
    model = LabFlowModel(
        arrival_times=(0.0, 0.0, 0.0, 0.0, 0.0, 20.0),
        n_analyzers=1,
        batch_capacity=4,
        processing_duration=20.0,
        max_batching_delay=20.0,
        simulation_duration=50.0,
    )
    model.run_horizon()

    b1 = model.batch_records[1]
    assert b1.size == 4
    assert b1.start_time == pytest.approx(0.0)
    assert b1.completion_time == pytest.approx(20.0)

    # Queue had 2 remaining (S5, S6) wait — let's double check:
    # 5 arrived at t=0: S1..S4 went into B1, S5 waited.
    # At t=20, S6 arrived: B2 has [S5, S6] triggered by S5's timeout at t=20!
    b2 = model.batch_records[2]
    assert b2.start_time == pytest.approx(20.0)
    assert b2.size == 2
    assert b2.trigger == "timeout"
    assert model.total_completed == 6

    # Also test exact full batch formed at completion+timeout instant (3 waiting + 1 arriving at t=20).
    model_full = LabFlowModel(
        arrival_times=(0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 20.0),
        n_analyzers=1,
        batch_capacity=4,
        processing_duration=20.0,
        max_batching_delay=20.0,
        simulation_duration=50.0,
    )
    model_full.run_horizon()
    b2_full = model_full.batch_records[2]
    assert b2_full.start_time == pytest.approx(20.0)
    assert b2_full.size == 4
    assert b2_full.trigger == "full_batch"
    assert model_full.total_completed == 8


def test_canceled_timeouts_leave_replacement_active() -> None:
    """Canceled scheduler entries cannot start a batch or consume a new timeout."""
    model = LabFlowModel(
        arrival_times=(0.0, 2.0, 4.0, 9.0, 11.0),
        n_analyzers=1,
        batch_capacity=2,
        processing_duration=2.0,
        max_batching_delay=5.0,
        simulation_duration=20.0,
    )
    model.run_until(0.0)
    first_timeout = model._timeout_event
    assert first_timeout is not None and first_timeout.time == 5.0

    model.run_until(4.0)
    assert first_timeout.CANCELED
    assert [kind for time, kind, _ in model.event_log if time == 4.0] == [
        "completion",
        "arrival",
    ]
    replacement = model._timeout_event
    assert replacement is not None and replacement.time == 9.0

    model.run_until(5.0)
    assert model._timeout_event is replacement
    assert len(model.batch_records) == 1

    model.run_until(9.0)
    assert replacement.CANCELED
    model.run_horizon()
    assert [
        (b.start_time, b.size, b.trigger) for b in model.batch_records.values()
    ] == [
        (2.0, 2, "full_batch"),
        (9.0, 2, "full_batch"),
        (16.0, 1, "timeout"),
    ]
    assert [sid for b in model.batch_records.values() for sid in b.sample_ids] == [
        sample.unique_id for sample in model.all_samples
    ]
    assert model.canceled_timeout_count == 2
    assert model.total_completed == 5
    assert model.is_conserved

    with pytest.raises(RuntimeError):
        model.all_samples[0].mark_processing(
            analyzer_id=model.analyzers[0].unique_id,
            batch_id=999,
            start_time=model.time,
        )


def test_recurring_arrivals_match_seeded_exponential_workload() -> None:
    """Both interval callback conventions preserve the Poisson arrival stream."""
    seed = 42
    rate = 0.25
    horizon = 60.0
    model = LabFlowModel(rng=seed, arrival_rate=rate, simulation_duration=horizon)
    callback = signature(model._next_interarrival)
    callback.bind(model)
    callback.bind(model, 0.0)

    rng = np.random.default_rng(seed)
    expected = []
    time = float(rng.exponential(1.0 / rate))
    while time <= horizon:
        expected.append(time)
        time += float(rng.exponential(1.0 / rate))

    model.run_horizon()
    assert len(expected) > 1
    assert [sample.arrival_time for sample in model.all_samples] == expected


def test_conservation_and_utilization_bounds_stochastic() -> None:
    """Conservation holds and utilization stays in [0, 1] across workloads."""
    for rate in (0.05, 0.2, 0.8):
        model = LabFlowModel(
            rng=77,
            arrival_rate=rate,
            n_analyzers=2,
            batch_capacity=4,
            processing_duration=20.0,
            max_batching_delay=15.0,
            simulation_duration=480.0,
        )
        for t in (60.0, 180.0, 320.0, 480.0):
            model.run_until(t)
            assert model.is_conserved
            assert 0.0 <= model.analyzer_utilization <= 1.0 + 1e-12
            for analyzer in model.analyzers:
                assert 0.0 <= analyzer.utilization <= 1.0 + 1e-12


def test_reproducibility_with_identical_seeds() -> None:
    """Identical seeds yield byte-for-byte equivalent runs; distinct seeds differ."""
    m1 = LabFlowModel(rng=42, arrival_rate=0.25)
    m2 = LabFlowModel(rng=42, arrival_rate=0.25)
    m3 = LabFlowModel(rng=43, arrival_rate=0.25)

    m1.run_horizon()
    m2.run_horizon()
    m3.run_horizon()

    assert m1.get_metrics() == m2.get_metrics()
    assert m1.event_log == m2.event_log
    assert [s.arrival_time for s in m1.all_samples] == [
        s.arrival_time for s in m2.all_samples
    ]
    assert [s.arrival_time for s in m1.all_samples] != [
        s.arrival_time for s in m3.all_samples
    ]


def test_unfinished_batch_handling_at_horizon() -> None:
    """Unfinished samples count toward utilization but not turnaround stats."""
    model = LabFlowModel(
        arrival_times=(470.0,),
        n_analyzers=1,
        batch_capacity=2,
        processing_duration=20.0,
        max_batching_delay=0.0,
        simulation_duration=480.0,
    )
    model.run_horizon()
    m = model.get_metrics()

    assert m["total_arrivals"] == 1
    assert m["total_completed"] == 0
    assert m["processing_count"] == 1
    assert m["waiting_count"] == 0
    assert m["conservation_ok"] is True
    assert m["mean_turnaround_time_min"] is None
    assert m["p95_turnaround_time_min"] is None
    assert m["analyzer_utilization"] == pytest.approx(10.0 / 480.0)


def test_uninterrupted_vs_segmented_runs() -> None:
    """Stepping in segments produces identical results to one continuous run."""
    uninterrupted = LabFlowModel(rng=2026, arrival_rate=0.25, max_batching_delay=12.0)
    uninterrupted.run_until(480.0)

    segmented_fixed = LabFlowModel(rng=2026, arrival_rate=0.25, max_batching_delay=12.0)
    for _ in range(8):
        segmented_fixed.run_for(60.0)

    segmented_irregular = LabFlowModel(
        rng=2026, arrival_rate=0.25, max_batching_delay=12.0
    )
    for t in (15.0, 42.5, 117.0, 240.0, 333.3, 479.9, 480.0):
        segmented_irregular.run_until(t)

    assert uninterrupted.get_metrics() == segmented_fixed.get_metrics()
    assert uninterrupted.get_metrics() == segmented_irregular.get_metrics()
    assert uninterrupted.event_log == segmented_fixed.event_log
    assert uninterrupted.event_log == segmented_irregular.event_log


def test_independence_from_observer_polling_frequency() -> None:
    """Observing metrics at fine vs coarse intervals does not alter execution."""
    coarse = LabFlowModel(rng=999, arrival_rate=0.22, max_batching_delay=0.0)
    coarse.run_until(480.0)

    fine = LabFlowModel(rng=999, arrival_rate=0.22, max_batching_delay=0.0)
    for _ in range(480):
        fine.run_for(1.0)
        _ = fine.get_metrics()
        _ = fine.analyzer_utilization

    assert coarse.get_metrics() == fine.get_metrics()
    assert coarse.event_log == fine.event_log
    assert coarse.timeline == fine.timeline


@pytest.mark.parametrize(
    "kwargs",
    [
        {"arrival_rate": 0.0},
        {"arrival_rate": -0.1},
        {"arrival_rate": float("nan")},
        {"arrival_rate": float("inf")},
        {"arrival_rate": True},
        {"n_analyzers": 0},
        {"n_analyzers": -2},
        {"n_analyzers": 1.5},
        {"n_analyzers": False},
        {"batch_capacity": 0},
        {"batch_capacity": 2.5},
        {"processing_duration": 0.0},
        {"processing_duration": -5.0},
        {"max_batching_delay": -1.0},
        {"max_batching_delay": float("inf")},
        {"simulation_duration": 0.0},
        {"simulation_duration": -10.0},
        {"arrival_times": (10.0, 5.0)},
        {"arrival_times": (-1.0, 2.0)},
        {"arrival_times": (1.0, float("nan"))},
    ],
)
def test_invalid_configuration_parameters(kwargs: dict) -> None:
    """Invalid scenario parameters raise ValueError."""
    with pytest.raises(ValueError):
        LabFlowScenario(**kwargs)


def test_rejects_both_scenario_and_rng() -> None:
    """Passing both a Scenario instance and rng raises ValueError."""
    scenario = LabFlowScenario(rng=1)
    with pytest.raises(ValueError):
        LabFlowModel(scenario=scenario, rng=2)
