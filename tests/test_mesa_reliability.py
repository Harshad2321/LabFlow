"""Local LabFlow probes for Mesa run control, recorders, and object lifetimes."""

import gc
import json
import sqlite3
from contextlib import closing, nullcontext
from copy import deepcopy
from weakref import ref

import pyarrow.parquet as pq
import pytest
from mesa.experimental.data_collection import (
    JSONRecorder,
    ParquetRecorder,
    Recorder,
    SQLRecorder,
)
from mesa.experimental.mesa_signals import ModelSignals
from mesa.time import Priority, Schedule

from labflow.dynamic import Arrival, DispatchPolicy, DynamicLabModel, Outage, Workload
from labflow.model import LabFlowModel


class RecordedLab(LabFlowModel):
    """Capture an arrival ledger in a Mesa table state at the event source."""

    def __init__(self) -> None:
        super().__init__(
            rng=42,
            arrival_times=(0, 1, 1, 3, 4),
            n_analyzers=1,
            batch_capacity=2,
            max_batching_delay=2,
            processing_duration=2,
            simulation_duration=6,
        )
        self.counts = self.states.track_model(
            "counts",
            ["total_arrivals", "waiting_count", "processing_count", "total_completed"],
        )
        self.ledger = self.states.track_table(
            "arrivals",
            ["sample_id", "arrived_at"],
            clear_schedule=Schedule(interval=1),
            schema={"sample_id": int, "arrived_at": float},
        )

    def _handle_arrival(self) -> None:
        super()._handle_arrival()
        sample = self.all_samples[-1]
        self.ledger.add_row(
            {"sample_id": sample.unique_id, "arrived_at": sample.arrival_time}
        )


@pytest.mark.parametrize("backend", ["memory", "json", "parquet", "sqlite"])
def test_recorder_exact_counts_and_arrival_ledger_across_pauses(backend, tmp_path):
    recorded = []
    for label, breaks in (("direct", (6,)), ("segmented", (0, 1, 1.5, 3, 5.5, 6))):
        model = RecordedLab()
        output = tmp_path / label
        if backend == "memory":
            recorder = Recorder(model)
            context = nullcontext(recorder)
        elif backend == "sqlite":
            output.mkdir()
            recorder = SQLRecorder(model, db_path=output / "lab.sqlite")
            context = recorder
        else:
            recorder_type = JSONRecorder if backend == "json" else ParquetRecorder
            recorder = recorder_type(model, output_dir=output, buffer_size=2)
            context = recorder

        with context:
            counts = recorder.record(model.counts, interval=1)
            arrivals = recorder.record(model.ledger, interval=1)
            for until in breaks:
                model.run_until(until)
                assert not model.stopped
                assert model.is_conserved
            assert counts.to_arrow()["time"].to_pylist() == list(range(6))
            model.stop()
            model.stop()
            tables = {"counts": counts.to_arrow(), "arrivals": arrivals.to_arrow()}
            if backend == "sqlite":
                assert recorder.conn.execute("SELECT 1").fetchone() == (1,)
        recorded.append(tables)

        assert [tuple(row.values()) for row in tables["counts"].to_pylist()] == [
            (0, 1, 1, 0, 0),
            (1, 3, 1, 2, 0),
            (2, 3, 1, 2, 0),
            (3, 4, 0, 2, 2),
            (4, 5, 1, 2, 2),
            (5, 5, 1, 0, 4),
            (6, 5, 0, 1, 4),
        ]
        assert [tuple(row.values()) for row in tables["arrivals"].to_pylist()] == [
            (sample.arrival_time, sample.unique_id, sample.arrival_time)
            for sample in model.all_samples
        ]
        for name, table in tables.items():
            if backend == "json":
                assert (
                    json.loads((output / f"{name}.json").read_text(encoding="utf-8"))
                    == table.to_pylist()
                )
            elif backend == "parquet":
                assert pq.read_table(output / f"{name}.parquet").equals(
                    table, check_metadata=False
                )
            elif backend == "sqlite":
                with closing(sqlite3.connect(output / "lab.sqlite")) as connection:
                    rows = connection.execute(
                        f"SELECT * FROM {name} ORDER BY time, rowid"
                    ).fetchall()
                assert rows == [tuple(row.values()) for row in table.to_pylist()]
        if backend == "sqlite":
            with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
                recorder.conn.execute("SELECT 1")

    assert recorded[0] == recorded[1]


def test_off_grid_stop_requires_explicit_capture_for_pending_arrival_rows():
    model = LabFlowModel(rng=42, arrival_times=(0.25,), simulation_duration=0.5)
    state = model.states.track_table(
        "arrivals",
        "sample_id",
        clear_schedule=Schedule(interval=1),
        schema={"sample_id": int},
    )
    recorder = Recorder(model)
    dataset = recorder.record(state, interval=1)

    def record_arrival() -> None:
        state.add_row({"sample_id": model.all_samples[0].unique_id})

    model.schedule_event(record_arrival, at=0.25, priority=Priority.LOW)
    model.run_horizon()
    model.stop()
    assert model.total_arrivals == 1
    assert dataset.to_arrow().num_rows == 0

    recorder.record_now("arrivals")
    assert dataset.to_arrow().to_pylist() == [
        {"time": 0.5, "sample_id": model.all_samples[0].unique_id}
    ]


def test_parquet_duplicate_output_creation_preserves_first_run(tmp_path):
    first = RecordedLab()
    second = RecordedLab()
    with ParquetRecorder(first, output_dir=tmp_path) as recorder:
        recorder.record(first.counts)
        first.run_horizon()
        first.stop()
    original = pq.read_table(tmp_path / "counts.parquet")
    assert original.num_rows == 7

    with (
        ParquetRecorder(second, output_dir=tmp_path) as recorder,
        pytest.raises(ValueError, match="exist"),
    ):
        recorder.record(second.counts)
    assert pq.read_table(tmp_path / "counts.parquet").equals(original)


def test_stop_in_event_finishes_callback_and_skips_same_time_arrival():
    model = LabFlowModel(rng=42, arrival_times=(0, 3), simulation_duration=6)
    model.stop_marker = 0
    recorder = Recorder(model)
    dataset = recorder.record(
        model.states.track_model("state", ["stop_marker", "total_arrivals"])
    )

    def stop_inside_event() -> None:
        with pytest.raises(RuntimeError, match="already running"):
            model.run_until(4)
        model.stop()
        model.stop_marker = 1

    model.schedule_event(stop_inside_event, at=3, priority=Priority.HIGH)
    model.run_horizon()
    assert model.stopped and model.time == 3
    assert model.total_arrivals == 1
    assert model.is_conserved
    assert dataset.to_arrow().to_pylist()[-1] == {
        "time": 3,
        "stop_marker": 1,
        "total_arrivals": 1,
    }
    for operation in (
        lambda: model.run_for(1),
        lambda: model.run_until(4),
        lambda: model.schedule_event(stop_inside_event, at=4),
    ):
        with pytest.raises(RuntimeError, match="stop"):
            operation()


def test_stop_before_time_advances_keeps_arrival_rows_at_actual_stop():
    model = RecordedLab()
    recorder = Recorder(model)
    counts = recorder.record(model.counts, interval=1)
    arrivals = recorder.record(model.ledger, interval=1)

    def stop_before_advance(signal) -> None:
        if model.time == 1:
            model.stop()

    model.observe("model", ModelSignals.TIME_ADVANCING, stop_before_advance)
    model.run_horizon()
    assert model.stopped and model.time == 1
    assert counts.to_arrow()["time"].to_pylist() == [0, 1]
    assert arrivals.to_arrow()["sample_id"].to_pylist() == [
        s.unique_id for s in model.all_samples
    ]
    assert arrivals.to_arrow()["time"].to_pylist() == [0, 1, 1]


def test_generator_pause_resumes_from_current_time_and_cancel_is_final():
    model = LabFlowModel(rng=42, arrival_times=(), simulation_duration=12)
    times = []

    def tick() -> None:
        times.append(model.time)

    generator = model.schedule_recurring(tick, Schedule(interval=2))
    model.run_until(3)
    assert generator.pause()
    assert not generator.pause()
    model.run_until(7)
    assert times == [2]
    assert generator.resume()
    assert not generator.resume()
    assert generator.next_scheduled_time == 9
    model.run_until(9)
    assert times == [2, 9]
    assert generator.cancel()
    assert not generator.cancel()
    with pytest.raises(ValueError, match="CANCELED"):
        generator.resume()
    model.run_horizon()
    assert times == [2, 9]


def test_copy_continues_pending_timeout_and_completion_independently():
    model = LabFlowModel(
        rng=42,
        arrival_times=(0, 1, 2, 10),
        n_analyzers=2,
        batch_capacity=2,
        max_batching_delay=4,
        processing_duration=3,
        simulation_duration=20,
    )
    model.run_until(2)
    clone = deepcopy(model)
    clone.run_horizon()
    assert model.time == 2
    assert model.total_arrivals == 3
    assert model.total_completed == 0
    model.run_horizon()
    assert clone.event_log == model.event_log
    assert clone.get_metrics() == model.get_metrics()


def test_copy_during_dynamic_breakdown_preserves_work_and_original_state():
    model = DynamicLabModel(
        Workload(20, (Arrival(0),), ((Outage(2, 6),),)),
        DispatchPolicy.FIFO,
        processing_duration=10,
    )
    model.run_until(4)
    clone = deepcopy(model)
    clone.run_horizon()
    assert model.processing_count == 1 and model.time == 4
    model.run_horizon()
    assert model.batch_records[1].completion_time == 14
    assert clone.batch_records == model.batch_records
    assert clone.get_metrics() == model.get_metrics()


def test_dynamic_pause_and_continuation_preserve_dispatch_and_repair_trace():
    workload = Workload(
        20, (Arrival(0), Arrival(4, emergency=True)), ((Outage(2, 6),),)
    )
    direct = DynamicLabModel(
        workload, DispatchPolicy.PRIORITY, batch_capacity=1, processing_duration=8
    )
    segmented = DynamicLabModel(
        workload, DispatchPolicy.PRIORITY, batch_capacity=1, processing_duration=8
    )
    direct.run_horizon()
    for until in (0, 1.5, 2, 3.5, 6, 14, 20):
        segmented.run_until(until)
        assert segmented.get_metrics()["conservation_ok"]
    assert direct.event_log == segmented.event_log
    assert direct.batch_records == segmented.batch_records
    assert direct.get_metrics() == segmented.get_metrics()


@pytest.mark.parametrize("keep", ["dataset", "arrow", "none"])
def test_recorder_lifetime_across_repeated_stopped_labs(keep):
    refs = []
    retained = []

    def one_shift(seed):
        model = LabFlowModel(rng=seed)
        recorder = Recorder(model)
        dataset = recorder.record(
            model.states.track_model("counts", "total_arrivals"), interval=10
        )
        model.run_horizon()
        model.stop()
        refs.append((ref(model), ref(recorder), ref(model.all_samples[0])))
        if keep == "dataset":
            retained.append(dataset)
        elif keep == "arrow":
            retained.append(dataset.to_arrow())

    for seed in range(8):
        one_shift(seed)
    gc.collect()
    assert sum(model() is not None for model, _, _ in refs) == (
        8 if keep == "dataset" else 0
    )
    assert sum(recorder() is not None for _, recorder, _ in refs) == (
        8 if keep == "dataset" else 0
    )
    assert sum(sample() is not None for _, _, sample in refs) == (
        8 if keep == "dataset" else 0
    )
    if keep == "arrow":
        assert all(table.num_rows == 49 for table in retained)
    retained.clear()
    gc.collect()
    assert all(reference() is None for objects in refs for reference in objects)
