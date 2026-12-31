"""Mesa-only reproduction of a fractional deadline ordering case in #4145."""

import platform

import mesa
from mesa import Model
from mesa.time import Priority


def event_order(second_arrival: float) -> list[tuple[float, str]]:
    model = Model(rng=42)
    trace = []

    def timeout() -> None:
        trace.append((model.time, "timeout"))

    def first_arrival() -> None:
        model.schedule_event(timeout, after=0.1, priority=Priority.LOW)

    def arrival() -> None:
        trace.append((model.time, "arrival"))

    model.schedule_event(first_arrival, at=0.7)
    model.schedule_event(arrival, at=second_arrival, priority=Priority.DEFAULT)
    model.run_until(0.9)
    return trace


if __name__ == "__main__":
    print(
        f"Python {platform.python_version()} | Mesa {mesa.__version__} | {mesa.__file__}"
    )
    print(f"Decimal tie: {event_order(0.8)}")
    print(f"Equal-float control: {event_order(0.7 + 0.1)}")
