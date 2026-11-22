"""Unit tests for sentinel_common.versions (P14)."""

from pathlib import Path
import sys
import pytest

# Ensure services/common is importable
common_dir = str(Path(__file__).resolve().parent.parent.parent / "services" / "common")
if common_dir not in sys.path:
    sys.path.insert(0, common_dir)

from sentinel_common.versions import compare, merge


# ---------------------------------------------------------------------------
# compare()
# ---------------------------------------------------------------------------

def test_compare_equal():
    a = {"n1": 1, "n2": 2}
    b = {"n1": 1, "n2": 2}
    assert compare(a, b) == "equal"


def test_compare_equal_empty():
    assert compare({}, {}) == "equal"


def test_compare_before():
    # a has lower counters than b
    a = {"n1": 1, "n2": 1}
    b = {"n1": 2, "n2": 1}
    assert compare(a, b) == "before"


def test_compare_after():
    a = {"n1": 3, "n2": 1}
    b = {"n1": 1, "n2": 1}
    assert compare(a, b) == "after"


def test_compare_concurrent():
    # a is ahead on n1, b is ahead on n2 -> concurrent
    a = {"n1": 2, "n2": 1}
    b = {"n1": 1, "n2": 2}
    assert compare(a, b) == "concurrent"


def test_compare_missing_key_treated_as_zero():
    # a has no entry for n2 (== 0), b has n2=1 -> a before b
    a = {"n1": 1}
    b = {"n1": 1, "n2": 1}
    assert compare(a, b) == "before"


def test_compare_before_missing_in_b():
    # b has no entry for n2 -> b's n2 is 0, a's n2=1 -> a after b
    a = {"n1": 1, "n2": 1}
    b = {"n1": 1}
    assert compare(a, b) == "after"


# ---------------------------------------------------------------------------
# merge()
# ---------------------------------------------------------------------------

def test_merge_takes_max():
    a = {"n1": 3, "n2": 1}
    b = {"n1": 1, "n2": 4}
    result = merge(a, b)
    assert result == {"n1": 3, "n2": 4}


def test_merge_disjoint_keys():
    a = {"n1": 2}
    b = {"n2": 5}
    result = merge(a, b)
    assert result == {"n1": 2, "n2": 5}


def test_merge_empty():
    assert merge({}, {}) == {}


def test_merge_equal_vectors():
    a = {"n1": 2, "n2": 2}
    result = merge(a, a.copy())
    assert result == a


def test_merge_does_not_mutate_inputs():
    a = {"n1": 1}
    b = {"n1": 5}
    merge(a, b)
    assert a == {"n1": 1}
    assert b == {"n1": 5}
