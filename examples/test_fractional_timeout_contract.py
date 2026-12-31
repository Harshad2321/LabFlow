"""Proposed acceptance test for review under Mesa #4145.

Run explicitly with pytest. The decimal case is expected to fail on the
two Mesa builds documented in LabFlow's validation report.
"""

from examples.reproduce_fractional_timeout import event_order


def test_arrival_priority_breaks_decimal_deadline_tie() -> None:
    assert [kind for _, kind in event_order(0.8)] == ["arrival", "timeout"]


def test_arrival_priority_breaks_equal_float_deadline_tie() -> None:
    assert [kind for _, kind in event_order(0.7 + 0.1)] == ["arrival", "timeout"]
