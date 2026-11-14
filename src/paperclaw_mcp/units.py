"""Addresses of source units: ``L1`` is the first line of the addressed text."""
from __future__ import annotations


def unit_id(index: int) -> str:
    """Address (``L5``) of the zero-based unit ``index``."""
    return f"L{index + 1}"


def unit_ids(first: int, last: int) -> tuple[str, ...]:
    """Addresses of the zero-based units ``first`` through ``last`` inclusive."""
    return tuple(unit_id(index) for index in range(first, last + 1))


def unit_index(unit: str) -> int:
    """Zero-based index of the address ``L5``."""
    return int(unit[1:]) - 1
