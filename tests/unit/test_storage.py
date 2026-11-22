"""Unit tests for the Sentinel Storage Node (P14).

Tests are pure-Python: they import app.store directly (no FastAPI needed)
and use a temporary SQLite file so each test is fully isolated.
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

import pytest

# ---------------------------------------------------------------------------
# Path setup
# ---------------------------------------------------------------------------
_root = Path(__file__).resolve().parent.parent.parent
for _p in [
    str(_root / "services" / "storage"),
    str(_root / "services" / "common"),
]:
    if _p not in sys.path:
        sys.path.insert(0, _p)

# ---------------------------------------------------------------------------
# Patch DATA_DIR before importing store so DB_PATH resolves to tmp dir
# ---------------------------------------------------------------------------
_tmp_dir = tempfile.mkdtemp()
os.environ["NODE_NAME"] = "storage-test"
os.environ["DATA_DIR"] = _tmp_dir

import importlib.util as _ilu

_store_path = str(_root / "services" / "storage" / "app" / "store.py")
_spec = _ilu.spec_from_file_location("storage_store", _store_path)
store = _ilu.module_from_spec(_spec)
_spec.loader.exec_module(store)

from sentinel_common.versions import compare, merge  # noqa: E402


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def fresh_db(tmp_path):
    """Each test gets its own fresh SQLite DB."""
    db = str(tmp_path / "store.db")
    store._stats["writes"] = 0
    store._stats["ignored_writes"] = 0
    store.init_db(db)
    yield db


# ---------------------------------------------------------------------------
# Health / basic DB init
# ---------------------------------------------------------------------------

def test_db_init_creates_table(fresh_db):
    # db_key_count should work on empty DB
    assert store.db_key_count(fresh_db) == 0


# ---------------------------------------------------------------------------
# First write
# ---------------------------------------------------------------------------

def test_first_write_accepted(fresh_db):
    applied, record = store.db_put("k1", "hello", {"n1": 1}, 1000.0, fresh_db)
    assert applied is True
    assert record["value"] == "hello"
    assert record["key"] == "k1"


def test_get_after_put(fresh_db):
    store.db_put("k1", "world", {"n1": 1}, 1000.0, fresh_db)
    record = store.db_get("k1", fresh_db)
    assert record is not None
    assert record["value"] == "world"


def test_get_missing_key_returns_none(fresh_db):
    assert store.db_get("no-such-key", fresh_db) is None


# ---------------------------------------------------------------------------
# Version ordering
# ---------------------------------------------------------------------------

def test_put_after_accepted(fresh_db):
    store.db_put("k2", "v1", {"n1": 1}, 1.0, fresh_db)
    applied, record = store.db_put("k2", "v2", {"n1": 2}, 2.0, fresh_db)
    assert applied is True
    assert record["value"] == "v2"


def test_put_before_rejected(fresh_db):
    store.db_put("k3", "new", {"n1": 2}, 2.0, fresh_db)
    applied, record = store.db_put("k3", "old", {"n1": 1}, 1.0, fresh_db)
    assert applied is False
    assert record["value"] == "new"  # original unchanged


def test_put_equal_version_rejected(fresh_db):
    store.db_put("k4", "first", {"n1": 1}, 1.0, fresh_db)
    applied, record = store.db_put("k4", "dup", {"n1": 1}, 1.0, fresh_db)
    # equal -> "equal" -> not "after" or "concurrent" -> rejected
    assert applied is False
    assert record["value"] == "first"


# ---------------------------------------------------------------------------
# Concurrent versions
# ---------------------------------------------------------------------------

def test_concurrent_newer_ts_accepted(fresh_db):
    store.db_put("k5", "base", {"n1": 1, "n2": 1}, 5.0, fresh_db)
    applied, record = store.db_put("k5", "concurrent", {"n1": 2, "n2": 0}, 10.0, fresh_db)
    assert applied is True
    assert record["value"] == "concurrent"


def test_concurrent_older_ts_rejected(fresh_db):
    store.db_put("k6", "base", {"n1": 1, "n2": 1}, 10.0, fresh_db)
    applied, record = store.db_put("k6", "stale", {"n1": 2, "n2": 0}, 5.0, fresh_db)
    assert applied is False
    assert record["value"] == "base"


def test_concurrent_same_ts_rejected(fresh_db):
    store.db_put("k7", "first", {"n1": 1, "n2": 1}, 5.0, fresh_db)
    applied, _ = store.db_put("k7", "conflict", {"n1": 2, "n2": 0}, 5.0, fresh_db)
    assert applied is False


# ---------------------------------------------------------------------------
# Version vector merge on accepted write
# ---------------------------------------------------------------------------

def test_version_merged_on_accept(fresh_db):
    store.db_put("k8", "a", {"n1": 1, "n2": 1}, 1.0, fresh_db)
    # Incoming after -> merged = max per node
    applied, record = store.db_put("k8", "b", {"n1": 1, "n2": 2}, 2.0, fresh_db)
    assert applied is True
    assert record["version"]["n2"] == 2


# ---------------------------------------------------------------------------
# Listing
# ---------------------------------------------------------------------------

def test_list_keys(fresh_db):
    for i in range(3):
        store.db_put(f"key{i}", f"v{i}", {"n1": 1}, float(i), fresh_db)
    keys = store.db_list(db_path=fresh_db)
    assert len(keys) == 3
    assert all("key" in k and "version" in k and "ts" in k for k in keys)


def test_list_keys_after_key(fresh_db):
    for i in range(5):
        store.db_put(f"key{i}", "x", {"n1": 1}, float(i), fresh_db)
    keys = store.db_list(after_key="key2", db_path=fresh_db)
    assert all(k["key"] > "key2" for k in keys)


def test_list_keys_limit(fresh_db):
    for i in range(10):
        store.db_put(f"item{i:02d}", "x", {"n1": 1}, 1.0, fresh_db)
    keys = store.db_list(limit=3, db_path=fresh_db)
    assert len(keys) == 3


# ---------------------------------------------------------------------------
# Stats
# ---------------------------------------------------------------------------

def test_stats_writes_and_ignored(fresh_db):
    store.db_put("s1", "a", {"n1": 1}, 1.0, fresh_db)
    store.db_put("s1", "b", {"n1": 2}, 2.0, fresh_db)
    store.db_put("s1", "c", {"n1": 1}, 0.5, fresh_db)  # older -> ignored
    assert store._stats["writes"] == 2
    assert store._stats["ignored_writes"] == 1


def test_key_count(fresh_db):
    store.db_put("a", "1", {"n1": 1}, 1.0, fresh_db)
    store.db_put("b", "2", {"n1": 1}, 1.0, fresh_db)
    assert store.db_key_count(fresh_db) == 2
