import pytest

from labflow.dynamic import (
    Arrival,
    DispatchPolicy,
    DynamicLabModel,
    Outage,
    Workload,
    generate_workload,
)
from labflow.dynamic_experiments import run_comparison


def test_overlapping_outages_pause_one_batch_without_counting_downtime_as_utilization():
    workload = Workload(
        20, (Arrival(0),), ((Outage(2, 6), Outage(4, 8, planned=True)),)
    )
    model = DynamicLabModel(workload, DispatchPolicy.FIFO, processing_duration=10)

    model.run_until(5)
    assert model.total_completed == 0
    assert model.processing_count == 1
    assert model.analyzers[0].busy_time == 2
    assert model.get_metrics()["conservation_ok"]

    model.run_until(10)
    assert model.processing_count == 1
    assert model.analyzers[0].busy_time == 4
    assert model.analyzers[0].batch_start_time == 0
    model.run_horizon()

    (batch,) = model.batch_records.values()
    assert (batch.start_time, batch.completion_time) == (0, 16)
    assert model.mean_turnaround_time == 16
    assert model.analyzer_utilization == 0.5
    assert model.get_metrics()["conservation_ok"]


def test_completion_at_breakdown_time_finishes_before_outage_blocks_new_batch():
    workload = Workload(25, (Arrival(0), Arrival(10)), ((Outage(10, 15),),))
    model = DynamicLabModel(workload, DispatchPolicy.FIFO, processing_duration=10)
    model.run_horizon()

    assert [
        (batch.start_time, batch.completion_time)
        for batch in model.batch_records.values()
    ] == [(0, 10), (15, 25)]
    assert model.get_metrics()["conservation_ok"]


def test_availability_policy_chooses_analyzer_with_later_maintenance():
    workload = Workload(30, (Arrival(0),), ((Outage(5, 15, planned=True),), ()))
    fixed = DynamicLabModel(
        workload, DispatchPolicy.FIXED, batch_capacity=1, processing_duration=10
    )
    aware = DynamicLabModel(
        workload, DispatchPolicy.AVAILABILITY, batch_capacity=1, processing_duration=10
    )
    for model in (fixed, aware):
        model.run_horizon()
        assert model.get_metrics()["conservation_ok"]

    assert (
        fixed.batch_records[1].analyzer_label,
        fixed.batch_records[1].completion_time,
    ) == ("A1", 20)
    assert (
        aware.batch_records[1].analyzer_label,
        aware.batch_records[1].completion_time,
    ) == ("A2", 10)


def test_adaptive_timeout_shortens_as_queue_grows():
    workload = Workload(30, (Arrival(0), Arrival(1)), ((),))
    fixed = DynamicLabModel(workload, DispatchPolicy.FIXED)
    adaptive = DynamicLabModel(workload, DispatchPolicy.ADAPTIVE)
    fixed.run_horizon()
    adaptive.run_horizon()

    assert fixed.batch_records[1].start_time == 12
    assert adaptive.batch_records[1].start_time == 6
    assert fixed.batch_records[1].size == adaptive.batch_records[1].size == 2


def test_emergency_precedence_with_fifo_within_each_class():
    workload = Workload(
        40, (Arrival(0), Arrival(1, emergency=True), Arrival(1, emergency=True)), ((),)
    )
    model = DynamicLabModel(
        workload, DispatchPolicy.PRIORITY, batch_capacity=2, processing_duration=10
    )
    model.run_horizon()

    routine, emergency_a, emergency_b = model.all_samples
    assert model.batch_records[1].sample_ids == (
        emergency_a.unique_id,
        emergency_b.unique_id,
    )
    assert model.batch_records[2].sample_ids == (routine.unique_id,)
    assert model.get_metrics()["mean_emergency_wait_time_min"] == 0
    assert model.get_metrics()["conservation_ok"]


def test_paired_seeded_comparison_is_reproducible_and_conserves_every_sample():
    seeds = (101, 102, 103)
    assert generate_workload(101) == generate_workload(101)
    assert generate_workload(101) != generate_workload(102)
    result = run_comparison(seeds)
    assert result == run_comparison(seeds)
    assert result["paired_arrivals_and_priorities_verified"]
    assert len(result["runs"]) == len(seeds) * len(DispatchPolicy)
    for row in result["runs"]:
        assert row["conservation_ok"]
        assert (
            row["total_arrivals"] == row["total_completed"] + row["unfinished_samples"]
        )
        assert (
            row["unfinished_samples"] == row["processing_count"] + row["waiting_count"]
        )
        assert 0 <= row["analyzer_utilization"] <= 1
        assert row["batch_fill_rate"] == pytest.approx(
            row["samples_started"] / (4 * row["batches_started"])
        )
