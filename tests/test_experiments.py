"""Tests for the LabFlow scenario experiment runner and exports."""

from __future__ import annotations

import csv
import json
from pathlib import Path

from labflow.experiments import default_policies, export_results, run_experiments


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
