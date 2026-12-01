"""Unit tests for Sentinel FS Master (P20).

Tests config loading, chunk planning, 3-zone least-used-first placement,
commit/get/list/delete lifecycle, 6-second heartbeat dead detection,
cluster replica counts, and JSONL op-log replay on restart.
"""

from __future__ import annotations

import importlib.util as _ilu
import json
import sys
import types
from pathlib import Path

import pytest

_root = Path(__file__).resolve().parent.parent.parent
_common = str(_root / "services" / "common")
if _common not in sys.path:
    sys.path.insert(0, _common)

from sentinel_common.config import get_fs_config  # noqa: E402

# Load services/fs_master/app under an isolated synthetic package to avoid 'app' collisions
_fs_app_dir = _root / "services" / "fs_master" / "app"
_PKG = "fs_master_app"
if _PKG not in sys.modules:
    _pkg = types.ModuleType(_PKG)
    _pkg.__path__ = [str(_fs_app_dir)]
    sys.modules[_PKG] = _pkg


def _load_pkg_mod(subname: str):
    full = f"{_PKG}.{subname}"
    if full in sys.modules:
        return sys.modules[full]
    spec = _ilu.spec_from_file_location(full, str(_fs_app_dir / f"{subname}.py"))
    assert spec is not None and spec.loader is not None
    mod = _ilu.module_from_spec(spec)
    mod.__package__ = _PKG
    sys.modules[full] = mod
    spec.loader.exec_module(mod)
    return mod


_load_pkg_mod("planner")
_load_pkg_mod("oplog")
_load_pkg_mod("cluster")
_store_mod = _load_pkg_mod("store")

FSMasterStore = _store_mod.FSMasterStore
FileAlreadyExistsError = _store_mod.FileAlreadyExistsError
FileNotFoundInStoreError = _store_mod.FileNotFoundInStoreError
NoChunkServersError = _store_mod.NoChunkServersError


class FakeClock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now


def _register_six_servers(store: FSMasterStore, used_map: dict[str, int] | None = None) -> None:
    zones = {
        "chunk-1": "zone-a",
        "chunk-2": "zone-b",
        "chunk-3": "zone-c",
        "chunk-4": "zone-a",
        "chunk-5": "zone-b",
        "chunk-6": "zone-c",
    }
    for srv, zone in zones.items():
        used = (used_map or {}).get(srv, 0)
        store.record_heartbeat(srv, zone, used_bytes=used, chunk_ids=[])


def test_config_yaml_has_fs_settings():
    cfg = get_fs_config(_root / "config.yaml")
    assert cfg["chunk_size_kb"] == 256
    assert cfg["replication"] == 3


def test_plan_5mb_file_produces_20_chunks_in_3_zones(tmp_path):
    clock = FakeClock()
    store = FSMasterStore(data_dir=tmp_path, config_path=_root / "config.yaml", time_fn=clock)
    _register_six_servers(store)

    server_zone = {
        "chunk-1": "zone-a",
        "chunk-2": "zone-b",
        "chunk-3": "zone-c",
        "chunk-4": "zone-a",
        "chunk-5": "zone-b",
        "chunk-6": "zone-c",
    }

    five_mb = 5 * 1024 * 1024
    meta = store.create_file("movie.bin", five_mb)

    assert meta["name"] == "movie.bin"
    assert meta["size_bytes"] == five_mb
    assert meta["chunk_count"] == 20
    assert meta["status"] == "pending"
    assert len(meta["chunks"]) == 20

    placements_per_server: dict[str, int] = {s: 0 for s in server_zone}
    for idx, ch in enumerate(meta["chunks"]):
        assert ch["index"] == idx
        assert ch["chunk_id"] == f"movie.bin_chunk_{idx}"
        assert ch["size_bytes"] == 256 * 1024
        assert ch["sha256"] is None
        locs = ch["locations"]
        assert len(locs) == 3
        assert len(set(locs)) == 3
        assert len({server_zone[s] for s in locs}) == 3
        for s in locs:
            placements_per_server[s] += 1

    # Virtual usage tracking spreads 20 * 3 = 60 replicas evenly across all 6 servers (10 each)
    assert all(cnt == 10 for cnt in placements_per_server.values())


def test_least_used_first_and_zone_fallback(tmp_path):
    clock = FakeClock()
    store = FSMasterStore(data_dir=tmp_path, config_path=_root / "config.yaml", time_fn=clock)

    # 2 servers in zone-a, 1 in zone-b, 1 in zone-c; chunk-4 is least used in zone-a
    store.record_heartbeat("chunk-1", "zone-a", used_bytes=5_000_000, chunk_ids=[])
    store.record_heartbeat("chunk-4", "zone-a", used_bytes=100, chunk_ids=[])
    store.record_heartbeat("chunk-2", "zone-b", used_bytes=200, chunk_ids=[])
    store.record_heartbeat("chunk-3", "zone-c", used_bytes=300, chunk_ids=[])

    meta = store.create_file("small.txt", 1024)
    locs = meta["chunks"][0]["locations"]
    assert locs == ["chunk-4", "chunk-2", "chunk-3"]

    # Fallback when only 2 zones exist: still picks 3 servers, least used first
    store2 = FSMasterStore(data_dir=tmp_path / "two_zones", config_path=_root / "config.yaml", time_fn=clock)
    store2.record_heartbeat("chunk-1", "zone-a", used_bytes=1000, chunk_ids=[])
    store2.record_heartbeat("chunk-4", "zone-a", used_bytes=100, chunk_ids=[])
    store2.record_heartbeat("chunk-2", "zone-b", used_bytes=200, chunk_ids=[])
    store2.record_heartbeat("chunk-5", "zone-b", used_bytes=900, chunk_ids=[])

    meta2 = store2.create_file("two_zone.bin", 1024)
    locs2 = meta2["chunks"][0]["locations"]
    assert len(locs2) == 3
    assert set(locs2) == {"chunk-4", "chunk-2", "chunk-5"}


def test_commit_get_list_delete_and_errors(tmp_path):
    clock = FakeClock()
    store = FSMasterStore(data_dir=tmp_path, config_path=_root / "config.yaml", time_fn=clock)

    # No alive servers -> NoChunkServersError
    with pytest.raises(NoChunkServersError):
        store.create_file("fail.bin", 1024)

    _register_six_servers(store)
    created = store.create_file("notes.txt", 300_000)
    assert created["chunk_count"] == 2
    assert created["chunks"][0]["size_bytes"] == 262_144
    assert created["chunks"][1]["size_bytes"] == 37_856

    with pytest.raises(FileAlreadyExistsError):
        store.create_file("notes.txt", 100)

    committed = store.commit_file(
        "notes.txt",
        {"notes.txt_chunk_0": "sha_0", "notes.txt_chunk_1": "sha_1"},
    )
    assert committed["status"] == "complete"
    assert committed["committed_at"] is not None
    assert [c["sha256"] for c in committed["chunks"]] == ["sha_0", "sha_1"]

    files = store.list_files()
    assert [f["name"] for f in files] == ["notes.txt"]

    fetched = store.get_file("notes.txt")
    assert fetched["status"] == "complete"
    assert len(fetched["chunks"]) == 2

    deleted = store.delete_file("notes.txt")
    assert deleted == {"status": "deleted", "name": "notes.txt"}
    assert store.list_files() == []

    with pytest.raises(FileNotFoundInStoreError):
        store.get_file("notes.txt")


def test_heartbeat_6s_dead_detection_and_cluster_replica_counts(tmp_path):
    clock = FakeClock(1000.0)
    store = FSMasterStore(data_dir=tmp_path, config_path=_root / "config.yaml", time_fn=clock)

    store.record_heartbeat("chunk-1", "zone-a", used_bytes=1024, chunk_ids=[])
    store.record_heartbeat("chunk-2", "zone-b", used_bytes=1024, chunk_ids=[])
    store.record_heartbeat("chunk-3", "zone-c", used_bytes=1024, chunk_ids=[])

    store.create_file("doc.dat", 100)
    cid = "doc.dat_chunk_0"

    # Chunk servers report storing doc.dat_chunk_0
    store.record_heartbeat("chunk-1", "zone-a", used_bytes=1124, chunk_ids=[cid])
    store.record_heartbeat("chunk-2", "zone-b", used_bytes=1124, chunk_ids=[cid])
    store.record_heartbeat("chunk-3", "zone-c", used_bytes=1124, chunk_ids=[cid])

    cluster = store.get_cluster_status()
    assert cluster["alive_count"] == 3
    assert cluster["dead_count"] == 0
    assert cluster["chunk_replica_counts"][cid] == 3
    assert cluster["under_replicated_chunks"] == []

    # Advance 5.9s -> still alive
    clock.advance(5.9)
    cluster_59 = store.get_cluster_status()
    assert cluster_59["alive_count"] == 3

    # Refresh chunk-1 and chunk-2, let chunk-3 pass 6.0s without heartbeat
    store.record_heartbeat("chunk-1", "zone-a", used_bytes=1124, chunk_ids=[cid])
    store.record_heartbeat("chunk-2", "zone-b", used_bytes=1124, chunk_ids=[cid])
    clock.advance(0.2)

    cluster_dead = store.get_cluster_status()
    assert cluster_dead["alive_count"] == 2
    assert cluster_dead["dead_count"] == 1
    by_srv = {s["server"]: s for s in cluster_dead["servers"]}
    assert by_srv["chunk-3"]["state"] == "dead"
    assert by_srv["chunk-1"]["state"] == "alive"
    assert by_srv["chunk-1"]["chunk_count"] == 1
    assert cluster_dead["chunk_replica_counts"][cid] == 2
    assert cluster_dead["under_replicated_chunks"] == [cid]

    # Heartbeat revives chunk-3
    store.record_heartbeat("chunk-3", "zone-c", used_bytes=1124, chunk_ids=[cid])
    revived = store.get_cluster_status()
    assert revived["alive_count"] == 3
    assert revived["chunk_replica_counts"][cid] == 3


def test_oplog_flushed_and_replayed_after_restart(tmp_path):
    clock = FakeClock(2000.0)
    store1 = FSMasterStore(data_dir=tmp_path, config_path=_root / "config.yaml", time_fn=clock)
    _register_six_servers(store1)

    store1.create_file("alpha.bin", 5 * 1024 * 1024)
    store1.create_file("beta.txt", 1024)
    store1.commit_file("beta.txt", {"beta.txt_chunk_0": "deadbeef"})
    store1.create_file("temp.tmp", 512)
    store1.delete_file("temp.tmp")

    assert store1.oplog_path.exists()
    lines = [ln for ln in store1.oplog_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert len(lines) == 5
    ops = [json.loads(ln)["op"] for ln in lines]
    assert ops == ["create_file", "create_file", "commit_file", "create_file", "delete_file"]

    expected_alpha = store1.get_file("alpha.bin")

    # Wipe SQLite completely so restart MUST rebuild solely by replaying fs_oplog.jsonl
    store1.db_path.unlink()
    assert not store1.db_path.exists()

    store2 = FSMasterStore(data_dir=tmp_path, config_path=_root / "config.yaml", time_fn=clock)
    assert store2.replayed_ops == 5

    files_after = store2.list_files()
    assert [f["name"] for f in files_after] == ["alpha.bin", "beta.txt"]

    alpha_after = store2.get_file("alpha.bin")
    assert alpha_after["chunk_count"] == 20
    assert alpha_after["chunks"] == expected_alpha["chunks"]

    beta_after = store2.get_file("beta.txt")
    assert beta_after["status"] == "complete"
    assert beta_after["chunks"][0]["sha256"] == "deadbeef"
