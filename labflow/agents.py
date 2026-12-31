"""Agent classes for the LabFlow continuous-time batching simulation."""

from __future__ import annotations

from enum import StrEnum
from typing import TYPE_CHECKING

from mesa import Agent

if TYPE_CHECKING:
    from mesa.time import Event

    from labflow.model import LabFlowModel


class SampleState(StrEnum):
    """Lifecycle states of a synthetic laboratory sample."""

    WAITING = "waiting"
    PROCESSING = "processing"
    COMPLETED = "completed"


class AnalyzerState(StrEnum):
    """Operating states of a laboratory analyzer."""

    IDLE = "idle"
    BUSY = "busy"


class Sample(Agent):
    """A synthetic laboratory sample moving through the batching workflow.

    Samples are created upon arrival and retained after completion so that
    conservation invariants and lifecycle timestamps remain auditable.

    Attributes:
        arrival_time: Simulation time (minutes) when the sample arrived.
        start_time: Simulation time when batch processing started, or None.
        completion_time: Simulation time when processing finished, or None.
        state: Current lifecycle state (waiting, processing, or completed).
        analyzer_id: ``unique_id`` of the assigned analyzer, or None.
        batch_id: Identifier of the assigned batch, or None.
    """

    def __init__(self, model: LabFlowModel) -> None:
        """Create a waiting sample stamped with the current model time."""
        super().__init__(model)
        self.arrival_time: float = float(model.time)
        self.start_time: float | None = None
        self.completion_time: float | None = None
        self.state: SampleState = SampleState.WAITING
        self.analyzer_id: int | None = None
        self.batch_id: int | None = None

    @property
    def wait_time(self) -> float | None:
        """Minutes spent waiting in the queue before processing started."""
        if self.start_time is None:
            return None
        return self.start_time - self.arrival_time

    @property
    def processing_time(self) -> float | None:
        """Minutes spent inside the analyzer once processing completed."""
        if self.start_time is None or self.completion_time is None:
            return None
        return self.completion_time - self.start_time

    @property
    def turnaround_time(self) -> float | None:
        """Total minutes from arrival to completion for finished samples."""
        if self.completion_time is None:
            return None
        return self.completion_time - self.arrival_time

    def mark_processing(
        self,
        *,
        analyzer_id: int,
        batch_id: int,
        start_time: float,
    ) -> None:
        """Transition the sample from WAITING to PROCESSING.

        Raises:
            RuntimeError: If the sample is not currently WAITING, preventing
                duplicate processing.
        """
        if self.state is not SampleState.WAITING:
            raise RuntimeError(
                f"Sample {self.unique_id} cannot start processing from state "
                f"'{self.state.value}'."
            )
        self.state = SampleState.PROCESSING
        self.analyzer_id = analyzer_id
        self.batch_id = batch_id
        self.start_time = float(start_time)

    def mark_completed(self, *, completion_time: float) -> None:
        """Transition the sample from PROCESSING to COMPLETED.

        Raises:
            RuntimeError: If the sample is not currently PROCESSING.
        """
        if self.state is not SampleState.PROCESSING:
            raise RuntimeError(
                f"Sample {self.unique_id} cannot complete from state "
                f"'{self.state.value}'."
            )
        self.state = SampleState.COMPLETED
        self.completion_time = float(completion_time)


class Analyzer(Agent):
    """A laboratory analyzer that processes batches of synthetic samples.

    Each analyzer handles at most one batch at a time, up to ``batch_capacity``
    samples, for a fixed ``processing_duration`` (in simulation minutes).

    Attributes:
        label: Human-readable identifier (e.g., ``"A1"``).
        batch_capacity: Maximum number of samples per batch.
        processing_duration: Batch processing time in simulation minutes.
        status: Current operating state (idle or busy).
        current_batch: Samples currently loaded in the analyzer.
        current_batch_id: Identifier of the active batch, or None.
        batch_start_time: Start timestamp of the active batch, or None.
        completed_busy_time: Cumulative minutes of completed batches.
        batches_started: Number of batches initiated by this analyzer.
        batches_completed: Number of batches finished by this analyzer.
        samples_completed: Number of samples finished by this analyzer.
    """

    def __init__(
        self,
        model: LabFlowModel,
        *,
        label: str,
        batch_capacity: int,
        processing_duration: float,
    ) -> None:
        """Create an idle analyzer agent."""
        super().__init__(model)
        self.label: str = label
        self.batch_capacity: int = batch_capacity
        self.processing_duration: float = float(processing_duration)
        self.status: AnalyzerState = AnalyzerState.IDLE
        self.current_batch: list[Sample] = []
        self.current_batch_id: int | None = None
        self.batch_start_time: float | None = None
        self.completed_busy_time: float = 0.0
        self.batches_started: int = 0
        self.batches_completed: int = 0
        self.samples_completed: int = 0

    @property
    def is_idle(self) -> bool:
        """Return True when the analyzer is not processing a batch."""
        return self.status is AnalyzerState.IDLE

    @property
    def busy_time(self) -> float:
        """Total busy time in minutes, including any batch still in progress."""
        if self.status is AnalyzerState.BUSY and self.batch_start_time is not None:
            return self.completed_busy_time + (self.model.time - self.batch_start_time)
        return self.completed_busy_time

    @property
    def utilization(self) -> float:
        """Fraction of elapsed simulation time spent processing batches."""
        if self.model.time == 0.0:
            return 0.0
        return self.busy_time / self.model.time

    def start_batch(self, samples: list[Sample], batch_id: int) -> None:
        """Load a batch of samples and schedule its completion event.

        Raises:
            RuntimeError: If the analyzer is already busy.
            ValueError: If the batch is empty or exceeds ``batch_capacity``.
        """
        if not self.is_idle:
            raise RuntimeError(f"Analyzer {self.label} is already busy.")
        if not samples:
            raise ValueError("Cannot start an empty batch.")
        if len(samples) > self.batch_capacity:
            raise ValueError(
                f"Batch size {len(samples)} exceeds analyzer capacity "
                f"{self.batch_capacity}."
            )

        now = float(self.model.time)
        self.status = AnalyzerState.BUSY
        self.current_batch = list(samples)
        self.current_batch_id = batch_id
        self.batch_start_time = now
        self.batches_started += 1

        for sample in self.current_batch:
            sample.mark_processing(
                analyzer_id=self.unique_id,
                batch_id=batch_id,
                start_time=now,
            )

        self._schedule_completion(self.processing_duration)

    def _schedule_completion(self, delay: float) -> Event:
        from labflow.model import EventPriority  # noqa: PLC0415

        return self.model.schedule_event(
            self._complete_batch,
            after=delay,
            priority=EventPriority.COMPLETION,
        )

    def _complete_batch(self) -> None:
        """Complete the active batch, update busy time, and notify the model."""
        if self.status is not AnalyzerState.BUSY or self.batch_start_time is None:
            raise RuntimeError(f"Analyzer {self.label} completed while idle.")

        now = float(self.model.time)
        completed_batch = self.current_batch
        batch_id = self.current_batch_id
        start_time = self.batch_start_time

        for sample in completed_batch:
            sample.mark_completed(completion_time=now)

        self.completed_busy_time = self.busy_time
        self.batches_completed += 1
        self.samples_completed += len(completed_batch)

        self.current_batch = []
        self.current_batch_id = None
        self.batch_start_time = None
        self.status = AnalyzerState.IDLE

        self.model._on_batch_completed(
            analyzer=self,
            batch_id=batch_id,
            samples=completed_batch,
            start_time=start_time,
            completion_time=now,
        )
