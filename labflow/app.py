"""Optional interactive Solara visualization for LabFlow.

Visualizes live simulation state driven by Mesa's ``SolaraViz``. All simulation
logic lives in ``labflow.model``; this UI strictly reads state and never alters
event scheduling or RNG draws.

Run with:
    solara run labflow/app.py
"""

from __future__ import annotations

import sys
from pathlib import Path

# Allow `solara run labflow/app.py` from the repository root even without an
# editable install, since Solara executes the script by path.
_REPO_ROOT = str(Path(__file__).resolve().parent.parent)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import matplotlib
import solara
from matplotlib.figure import Figure
from mesa.visualization import Slider, SolaraViz
from mesa.visualization.utils import update_counter

from labflow.agents import AnalyzerState
from labflow.model import LabFlowModel

matplotlib.use("Agg")

BLUE = "#2563eb"
ORANGE = "#ea580c"
GREEN = "#16a34a"
SLATE = "#64748b"

model_params = {
    "rng": {
        "type": "InputText",
        "value": 42,
        "label": "Random Seed",
    },
    "arrival_rate": Slider("Arrival rate (samples/min)", 0.20, 0.05, 0.60, 0.05),
    "n_analyzers": Slider("Analyzers", 2, 1, 6, 1),
    "batch_capacity": Slider("Batch capacity", 4, 1, 10, 1),
    "processing_duration": Slider("Batch duration (min)", 20.0, 5.0, 60.0, 5.0),
    "max_batching_delay": Slider("Max batching delay (min)", 30.0, 0.0, 60.0, 5.0),
    "simulation_duration": Slider("Horizon (min)", 480.0, 60.0, 960.0, 60.0),
}


def _create_model(
    rng: int | str = 42,
    arrival_rate: float = 0.20,
    n_analyzers: int = 2,
    batch_capacity: int = 4,
    processing_duration: float = 20.0,
    max_batching_delay: float = 30.0,
    simulation_duration: float = 480.0,
) -> LabFlowModel:
    return LabFlowModel(
        rng=int(rng),
        arrival_rate=float(arrival_rate),
        n_analyzers=int(n_analyzers),
        batch_capacity=int(batch_capacity),
        processing_duration=float(processing_duration),
        max_batching_delay=float(max_batching_delay),
        simulation_duration=float(simulation_duration),
    )


def _fmt_opt(value: float | None, suffix: str = " min") -> str:
    return "n/a" if value is None else f"{value:.2f}{suffix}"


@solara.component
def SummaryStats(model: LabFlowModel):
    """Display live sample counts, conservation status, and turnaround metrics."""
    update_counter.get()
    m = model.get_metrics()
    with solara.Card("Summary Metrics (read-only)"), solara.Row(gap="16px"):
        solara.Markdown(
            f"**Time:** {m['simulation_time_min']:.1f} min  \n"
            f"**Arrivals:** {m['total_arrivals']}  \n"
            f"**Completed:** {m['total_completed']}  \n"
            f"**Waiting:** {m['waiting_count']}  \n"
            f"**Processing:** {m['processing_count']}  \n"
            f"**Conserved:** {'Yes' if m['conservation_ok'] else 'No'}"
        )
        solara.Markdown(
            f"**Mean wait (started):** {_fmt_opt(m['mean_wait_time_min'])}  \n"
            f"**Median wait (started):** {_fmt_opt(m['median_wait_time_min'])}  \n"
            f"**Mean TAT (completed):** {_fmt_opt(m['mean_turnaround_time_min'])}  \n"
            f"**P95 TAT (completed):** {_fmt_opt(m['p95_turnaround_time_min'])}  \n"
            f"**Batch fill rate:** {_fmt_opt(m['batch_fill_rate'], '')}  \n"
            f"**Throughput:** {m['throughput_per_hour']:.2f} / hr"
        )


@solara.component
def QueueTimelinePlot(model: LabFlowModel):
    """Plot exact event-driven queue length and completed samples over time."""
    update_counter.get()
    points = model.timeline
    times = [p.time for p in points] + [float(model.time)]
    queue_len = [p.queue_length for p in points] + [model.waiting_count]
    completed = [p.completed_samples for p in points] + [model.total_completed]

    fig = Figure(figsize=(7, 3.6), layout="constrained")
    ax1 = fig.subplots()
    ax1.step(times, queue_len, where="post", color=BLUE, linewidth=2, label="Queue")
    ax1.set_title("FIFO Queue Length & Completed Samples", loc="left")
    ax1.set_xlabel("Simulation time (minutes)")
    ax1.set_ylabel("Samples waiting", color=BLUE)
    ax1.set_ylim(bottom=0)
    ax1.grid(color="#e5e7eb")
    ax1.spines[["top"]].set_visible(False)

    ax2 = ax1.twinx()
    ax2.step(
        times,
        completed,
        where="post",
        color=GREEN,
        linestyle="--",
        linewidth=1.5,
        label="Completed",
    )
    ax2.set_ylabel("Completed samples", color=GREEN)
    ax2.set_ylim(bottom=0)
    ax2.spines[["top"]].set_visible(False)
    solara.FigureMatplotlib(fig)


@solara.component
def AnalyzerStatusPlot(model: LabFlowModel):
    """Plot per-analyzer utilization and current operating status."""
    update_counter.get()
    labels = [
        f"{a.label} ({'BUSY ' + str(len(a.current_batch)) + '/' + str(a.batch_capacity) if a.status is AnalyzerState.BUSY else 'IDLE'})"
        for a in model.analyzers
    ]
    utils = [a.utilization * 100.0 for a in model.analyzers]
    colors = [
        ORANGE if a.status is AnalyzerState.BUSY else SLATE for a in model.analyzers
    ]

    fig = Figure(figsize=(7, 3.2), layout="constrained")
    ax = fig.subplots()
    ax.barh(labels, utils, color=colors)
    ax.set_xlim(0, 100)
    ax.set_xlabel("Utilization (%) — includes unfinished batch time")
    ax.set_title("Analyzer Status & Utilization", loc="left")
    ax.grid(axis="x", color="#e5e7eb")
    ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
    solara.FigureMatplotlib(fig)


@solara.component
def TurnaroundDistributionPlot(model: LabFlowModel):
    """Histogram of turnaround times for completed samples only."""
    update_counter.get()
    tats = [
        s.turnaround_time
        for s in model.completed_samples
        if s.turnaround_time is not None
    ]
    fig = Figure(figsize=(7, 3.2), layout="constrained")
    ax = fig.subplots()
    ax.set_title("Completed Sample Turnaround Time", loc="left")
    ax.set_xlabel("Turnaround time (minutes)")
    ax.set_ylabel("Samples")
    if tats:
        ax.hist(tats, bins=min(15, max(5, len(tats) // 3)), color=BLUE, alpha=0.8)
    else:
        ax.text(
            0.5,
            0.5,
            "No completed samples yet",
            ha="center",
            va="center",
            transform=ax.transAxes,
            color=SLATE,
        )
    ax.grid(axis="y", color="#e5e7eb")
    ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
    solara.FigureMatplotlib(fig)


page = SolaraViz(
    _create_model,
    components=[
        SummaryStats,
        QueueTimelinePlot,
        AnalyzerStatusPlot,
        TurnaroundDistributionPlot,
    ],
    model_params=model_params,
    name="LabFlow — Laboratory Batching Simulator",
    render_interval=5,
)
page  # noqa: B018
