"""Tests for the LabFlow scenario experiment runner and exports."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest
from mesa.experimental.scenarios import DiskStore, RunId

import labflow.experiments as experiments
from labflow.experiments import (
    ExperimentScenario,
    LabFlowRunConfiguration,
    default_policies,
    export_results,
    run_experiments,
    run_scenario_experiments,
)
from labflow.model import LabFlowModel


def test_experiments_common_arrivals_and_exports(tmp_path: Path) -> None:
    """Experiment runner compares three policies with identical arrivals and exports CSV/JSON."""
    seeds = (11, 22, 33)
    policies = default_policies()
    assert len(policies) == 3

    per_run, summary, common_ok = run_experiments(policies=policies, seeds=seeds)

    assert len(per_run) == 9
    assert len(summary) == 3
    assert common_ok is True
    assert all(row["conservation_ok"] for row in per_run)
    assert all(s["all_conserved"] for s in summary)

    csv_path, json_path = export_results(
        tmp_path,
        per_run,
        summary,
        common_arrivals_verified=common_ok,
        seeds=seeds,
    )
    assert csv_path.exists()
    assert json_path.exists()

    with csv_path.open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 9

    payload = json.loads(json_path.read_text(encoding="utf-8"))
    assert payload["common_arrivals_verified"] is True
    assert payload["seeds"] == list(seeds)
    assert len(payload["summary"]) == 3
    assert len(payload["runs"]) == 9


def test_mesa_process_sweep_matches_sequential_and_legacy(tmp_path: Path) -> None:
    seeds = (22, 11, 33)
    sequential = run_scenario_experiments(seeds=seeds)
    parallel = run_scenario_experiments(
        seeds=seeds, store_dir=tmp_path / "store", workers=2
    )
    manual_runs, manual_summary, paired = run_experiments(seeds=seeds)

    assert parallel == sequential == run_scenario_experiments(seeds=seeds)
    assert sequential.common_arrivals_verified is paired is True
    assert sequential.summary == manual_summary
    assert sequential.incomplete_runs == []
    assert [(row["scenario_id"], row["replication_id"]) for row in parallel.runs] == [
        (scenario_id, replication_id)
        for scenario_id in range(3)
        for replication_id in range(3)
    ]
    assert [
        {
            key: value
            for key, value in row.items()
            if key not in {"scenario_id", "replication_id"}
        }
        for row in parallel.runs
    ] == manual_runs
    with DiskStore.from_directory(tmp_path / "store", ExperimentScenario) as store:
        for scenario_id, policy in enumerate(default_policies()):
            for replication_id, seed in enumerate(seeds):
                baseline = LabFlowModel(scenario=policy.to_scenario(seed))
                baseline.run_horizon()
                outcome = store.retrieve_output(RunId(scenario_id, replication_id))
                assert list(outcome["labflow"]["arrival_stream"].iloc[0]) == [
                    sample.arrival_time for sample in baseline.all_samples
                ]

    outputs = [
        export_results(
            tmp_path / name,
            result.runs,
            result.summary,
            common_arrivals_verified=result.common_arrivals_verified,
            seeds=result.seeds,
            incomplete_runs=result.incomplete_runs,
        )
        for name, result in (("sequential", sequential), ("parallel", parallel))
    ]
    for first, second in zip(*outputs, strict=True):
        assert first.read_bytes() == second.read_bytes()
    csv_path, json_path = outputs[0]
    with csv_path.open(encoding="utf-8", newline="") as stream:
        assert [
            (int(r["scenario_id"]), int(r["replication_id"]))
            for r in csv.DictReader(stream)
        ] == [(r["scenario_id"], r["replication_id"]) for r in parallel.runs]
    assert json.loads(json_path.read_text(encoding="utf-8"))["runs"] == parallel.runs


def test_disk_store_resumes_after_interrupt_without_rerunning_successes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_dir = tmp_path / "interrupted"
    seeds = (11, 22)
    run_model = LabFlowRunConfiguration.run_model

    def interrupt_on_second_run(config, model):
        if model.scenario.replication_id == 1:
            raise KeyboardInterrupt
        run_model(config, model)

    with monkeypatch.context() as patch:
        patch.setattr(LabFlowRunConfiguration, "run_model", interrupt_on_second_run)
        with pytest.raises(KeyboardInterrupt):
            run_scenario_experiments(seeds=seeds, store_dir=store_dir)

    status_log = store_dir / "status.log"
    committed = status_log.read_text(encoding="utf-8")
    with DiskStore.from_directory(store_dir, ExperimentScenario) as store:
        assert set(store.succeeded()) == {RunId(0, 0)}
        assert len(store.pending()) == 5

    recovered = run_scenario_experiments(store_dir=store_dir, workers=2, resume=True)
    assert recovered == run_scenario_experiments(seeds=seeds)
    assert len(recovered.runs) == 6
    with DiskStore.from_directory(store_dir, ExperimentScenario) as store:
        assert len(store.succeeded()) == 6
        assert store.pending() == {}
    completed_log = status_log.read_text(encoding="utf-8")
    assert completed_log.startswith(committed)
    assert completed_log[len(committed) :].count("SUCCEEDED") == 5

    assert run_scenario_experiments(store_dir=store_dir, resume=True) == recovered
    assert status_log.read_text(encoding="utf-8") == completed_log


class FailingRunConfiguration(LabFlowRunConfiguration):
    def run_model(self, model: LabFlowModel) -> None:
        if (model.scenario.scenario_id, model.scenario.replication_id) == (0, 1):
            raise RuntimeError("injected analyzer failure")
        super().run_model(model)


def test_process_failure_is_reported_and_excluded_from_metrics(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(experiments, "LabFlowRunConfiguration", FailingRunConfiguration)
    store_dir = tmp_path / "failed"
    with pytest.warns(UserWarning, match="injected analyzer failure"):
        result = run_scenario_experiments(
            seeds=(11, 22), store_dir=store_dir, workers=2
        )

    assert len(result.runs) == 5
    assert len(result.incomplete_runs) == 1
    assert not result.common_arrivals_verified
    assert [row["n_seeds"] for row in result.summary] == [1, 2, 2]
    (failed,) = result.incomplete_runs
    assert (
        failed["scenario_id"],
        failed["replication_id"],
        failed["seed"],
        failed["status"],
    ) == (
        0,
        1,
        22,
        "FAILED",
    )
    assert failed["failure"]["origin"] == "running"
    assert failed["failure"]["exception_type"] == "RuntimeError"
    assert failed["failure"]["message"] == "injected analyzer failure"
    assert "RuntimeError: injected analyzer failure" in failed["failure"]["traceback"]
    with DiskStore.from_directory(store_dir, ExperimentScenario) as store:
        assert set(store.failed()) == {RunId(0, 1)}
    _, path = export_results(
        tmp_path,
        result.runs,
        result.summary,
        common_arrivals_verified=result.common_arrivals_verified,
        seeds=result.seeds,
        incomplete_runs=result.incomplete_runs,
    )
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["expected_runs"] == 6
    assert payload["incomplete_runs"] == result.incomplete_runs


@pytest.mark.parametrize("seeds", [(11, 33), (33, 11)])
def test_disk_store_preserves_schema_for_empty_and_populated_arrival_streams(
    tmp_path: Path,
    seeds: tuple[int, ...],
) -> None:
    policies = default_policies(simulation_duration=1.0)
    result = run_scenario_experiments(policies, seeds, store_dir=tmp_path / "mixed")
    assert result == run_scenario_experiments(policies, seeds)
    assert result.common_arrivals_verified
    for row in result.runs:
        if row["seed"] == 11:
            assert row["total_arrivals"] == 0
            assert row["mean_wait_time_min"] is None
        else:
            assert row["total_arrivals"] > 0
