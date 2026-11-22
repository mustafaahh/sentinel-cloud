"""Version vectors for Sentinel Cloud storage nodes (P14).

A version vector is a dict mapping node name -> int counter.
Provides compare() and merge() operations.
"""

from __future__ import annotations

from typing import Literal

VersionVector = dict[str, int]
CompareResult = Literal["before", "after", "equal", "concurrent"]


def compare(a: VersionVector, b: VersionVector) -> CompareResult:
    """Compare two version vectors.

    Returns:
        "before"     – a is strictly dominated by b (a happened before b)
        "after"      – a strictly dominates b (a happened after b)
        "equal"      – a == b component-wise
        "concurrent" – neither dominates; the writes conflict
    """
    all_keys = set(a) | set(b)

    a_le_b = all(a.get(k, 0) <= b.get(k, 0) for k in all_keys)
    b_le_a = all(b.get(k, 0) <= a.get(k, 0) for k in all_keys)

    if a_le_b and b_le_a:
        return "equal"
    if a_le_b:
        return "before"
    if b_le_a:
        return "after"
    return "concurrent"


def merge(a: VersionVector, b: VersionVector) -> VersionVector:
    """Return a new version vector taking the maximum per node."""
    all_keys = set(a) | set(b)
    return {k: max(a.get(k, 0), b.get(k, 0)) for k in all_keys}
