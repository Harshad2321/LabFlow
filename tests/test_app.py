"""Optional smoke test for the LabFlow Solara visualization app."""

from __future__ import annotations

import runpy
from pathlib import Path

import pytest


def test_solara_app_renders_if_available() -> None:
    """Skip cleanly when Solara dependencies are unavailable; otherwise render."""
    solara = pytest.importorskip("solara")
    pytest.importorskip("matplotlib")

    app_path = Path(__file__).resolve().parent.parent / "labflow" / "app.py"
    namespace = runpy.run_path(str(app_path))
    _, context = solara.render(namespace["page"], handle_error=False)
    context.close()
