"""Unit tests for P32 zero-loss quorum voting, prefix listing, caching, and integrity."""

from __future__ import annotations

import asyncio
import importlib.util as _ilu
import json
from pathlib import Path
import sys
import time
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

_root = Path(__file__).resolve().parents[2]
for _p in (
    str(_root),
    str(_root / "services" / "common"),
    str(_root / "services" / "api" / "app"),
    str(_root / "services" / "controller"),
):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from sentinel_common.config import get_polls_config  # noqa: E402
from sentinel_common.versions import compare, merge  # noqa: E402
import quorum as quorum_mod  # noqa: E402
from cache import CacheClient  # noqa: E402
from voting import (  # noqa: E402
    VoteValidationError,
    compute_poll_results,
    submit_vote,
)
from vote_integrity import VoteIntegrityTracker  # noqa: E402


def _load_storage_store():
    mod_name = "storage_store_p32"
    if mod_name in sys.modules:
        return sys.modules[mod_name]
    spec = _ilu.spec_from_file_location(
        mod_name, str(_root / "services" / "storage" / "app" / "store.py")
    )
    assert spec is not None and spec.loader is not None
    mod = _ilu.module_from_spec(spec)
    sys.modules[mod_name] = mod
    spec.loader.exec_module(mod)
    return mod


store = _load_storage_store()


class _FakeStorageNode:
    def __init__(self, name: str, alive: bool = True) -> None:
        self.name = name
        self.alive = alive
        self.data: dict[str, dict[str, Any]] = {}

    def seed(self, key: str, value: str, version: dict[str, int], ts: float) -> None:
        self.data[key] = {
            "key": key,
            "value": value,
            "version": dict(version),
            "ts": ts,
            "deleted": False,
        }

    def put(self, key: str, value: str, version: dict[str, int], ts: float) -> dict[str, Any]:
        existing = self.data.get(key)
        if existing is None:
            self.seed(key, value, version, ts)
            return {"applied": True, "record": dict(self.data[key])}
        rel = compare(version, existing["version"])
        applied = rel == "after" or (rel == "concurrent" and ts > existing["ts"])
        if applied:
            self.seed(key, value, merge(version, existing["version"]), ts)
        return {"applied": applied, "record": dict(self.data[key])}

    def list_keys(
        self,
        *,
        prefix: str | None = None,
        after_key: str | None = None,
        limit: int = 100,
        include_values: bool = False,
    ) -> list[dict[str, Any]]:
        keys = sorted(self.data.keys())
        if prefix:
            keys = [k for k in keys if k.startswith(prefix)]
        if after_key:
            keys = [k for k in keys if k > after_key]
        out = []
        for k in keys[:limit]:
            rec = self.data[k]
            item: dict[str, Any] = {
                "key": k,
                "version": dict(rec["version"]),
                "ts": rec["ts"],
            }
            if include_values:
                item["value"] = rec["value"]
            out.append(item)
        return out


class _FakeAsyncClient:
    def __init__(self, nodes: dict[str, _FakeStorageNode]) -> None:
        self.nodes = nodes
        self.is_closed = False

    def _resolve_node(self, url: str) -> tuple[_FakeStorageNode, str, dict[str, list[str]]]:
        parsed = urlparse(url)
        host = parsed.hostname or ""
        node = self.nodes.get(host)
        if node is None or not node.alive:
            raise httpx.ConnectError(f"Connection refused: {host}")
        return node, parsed.path, parse_qs(parsed.query)

    async def get(self, url: str, params=None, headers=None):
        node, path, qs = self._resolve_node(url)
        if params:
            for k, v in params.items():
                qs[k] = [str(v)]
        if path == "/store":
            prefix = qs.get("prefix", [None])[0]
            after_key = qs.get("after_key", [None])[0]
            limit = int(qs.get("limit", ["100"])[0])
            include_values = qs.get("include_values", ["false"])[0].lower() in ("1", "true")
            return httpx.Response(
                200,
                json={
                    "keys": node.list_keys(
                        prefix=prefix,
                        after_key=after_key,
                        limit=limit,
                        include_values=include_values,
                    )
                },
            )
        if path.startswith("/store/"):
            key = path[len("/store/"):]
            rec = node.data.get(key)
            if rec is None:
                return httpx.Response(404, json={"detail": "Not found"})
            return httpx.Response(200, json=dict(rec))
        return httpx.Response(404, json={"detail": "Unknown"})

    async def put(self, url: str, json=None, headers=None):
        node, path, _ = self._resolve_node(url)
        if path.startswith("/store/"):
            key = path[len("/store/"):]
            res = node.put(key, json["value"], json["version"], json["ts"])
            return httpx.Response(200, json=res)
        return httpx.Response(404, json={"detail": "Unknown"})

    async def aclose(self):
        self.is_closed = True


class _FakeAsyncRedis:
    def __init__(self, clock=time.monotonic) -> None:
        self._store: dict[str, tuple[str, float | None]] = {}
        self._clock = clock
        self.fail = False

    def _prune(self, key: str) -> None:
        item = self._store.get(key)
        if item is not None and item[1] is not None and self._clock() >= item[1]:
            self._store.pop(key, None)

    async def ping(self):
        if self.fail:
            raise RuntimeError("redis down")
        return True

    async def get(self, key: str):
        if self.fail:
            raise RuntimeError("redis down")
        self._prune(key)
        item = self._store.get(key)
        return item[0] if item else None

    async def set(self, key: str, value: str, nx: bool = False, ex: int | None = None, px: int | None = None):
        if self.fail:
            raise RuntimeError("redis down")
        self._prune(key)
        if nx and key in self._store:
            return False
        exp = None
        if ex is not None:
            exp = self._clock() + float(ex)
        elif px is not None:
            exp = self._clock() + float(px) / 1000.0
        self._store[key] = (str(value), exp)
        return True

    async def delete(self, key: str):
        if self.fail:
            raise RuntimeError("redis down")
        return 1 if self._store.pop(key, None) is not None else 0

    async def incr(self, key: str):
        if self.fail:
            raise RuntimeError("redis down")
        val = int((await self.get(key)) or "0") + 1
        self._store[key] = (str(val), None)
        return val

    async def incrby(self, key: str, amount: int):
        if self.fail:
            raise RuntimeError("redis down")
        val = int((await self.get(key)) or "0") + amount
        self._store[key] = (str(val), None)
        return val


def test_polls_config_and_vote_site_files():
    polls = get_polls_config(_root / "config.yaml")
    assert "demo" in polls
    assert len(polls["demo"]["options"]) == 4

    vote_dir = _root / "services" / "sites" / "vote"
    html = (vote_dir / "index.html").read_text(encoding="utf-8")
    css = (vote_dir / "style.css").read_text(encoding="utf-8")
    js = (vote_dir / "app.js").read_text(encoding="utf-8")
    assert "app.js" in html and "style.css" in html
    assert len(css.strip()) > 20
    assert "/api/vote/intent" in js and "/vote" in js and "/results" in js


def test_storage_db_list_prefix_and_pagination(tmp_path: Path):
    db = str(tmp_path / "store.db")
    store.init_db(db)
    store.db_put("other:1", "x", {"n": 1}, 1.0, db)
    store.db_put("vote:demo:a1", '{"option":"Self-Healing"}', {"n": 1}, 1.0, db)
    store.db_put("vote:demo:a2", '{"option":"Chaos Defense"}', {"n": 1}, 2.0, db)
    store.db_put("vote:demo_2:b1", '{"option":"X"}', {"n": 1}, 3.0, db)
    store.db_put("vote:other:z1", '{"option":"Y"}', {"n": 1}, 4.0, db)

    page1 = store.db_list(prefix="vote:demo:", limit=1, include_values=True, db_path=db)
    assert len(page1) == 1
    assert page1[0]["key"] == "vote:demo:a1"
    assert page1[0]["value"] == '{"option":"Self-Healing"}'

    page2 = store.db_list(
        prefix="vote:demo:", after_key=page1[0]["key"], limit=10, include_values=True, db_path=db
    )
    assert [r["key"] for r in page2] == ["vote:demo:a2"]


def test_quorum_list_prefix_merges_r_nodes_and_enforces_quorum():
    nodes = {
        "storage-1": _FakeStorageNode("storage-1"),
        "storage-2": _FakeStorageNode("storage-2"),
        "storage-3": _FakeStorageNode("storage-3", alive=False),
    }
    nodes["storage-1"].seed("vote:demo:v1", "A", {"api-1": 1}, 10.0)
    nodes["storage-1"].seed("vote:demo:v2", "A_old", {"api-1": 1}, 10.0)
    nodes["storage-2"].seed("vote:demo:v2", "B_new", {"api-1": 2}, 20.0)
    nodes["storage-2"].seed("vote:demo:v3", "C", {"api-1": 1}, 15.0)
    nodes["storage-2"].seed("unrelated:1", "Z", {"api-1": 1}, 15.0)

    sc = quorum_mod.StorageClient(hosts=["storage-1", "storage-2", "storage-3"], node_name="api-1")
    sc._client = _FakeAsyncClient(nodes)  # type: ignore[assignment]

    merged = asyncio.run(sc.list_prefix("vote:demo:"))
    assert merged["quorum_met"] is True
    assert set(merged["nodes_answered"]) == {"storage-1", "storage-2"}
    by_k = {item["key"]: item for item in merged["keys"]}
    assert set(by_k.keys()) == {"vote:demo:v1", "vote:demo:v2", "vote:demo:v3"}
    assert by_k["vote:demo:v2"]["value"] == "B_new"

    # Drop storage-2 -> only 1 node (< R=2) -> QuorumNotMet
    nodes["storage-2"].alive = False
    with pytest.raises(quorum_mod.QuorumNotMet):
        asyncio.run(sc.list_prefix("vote:demo:"))


def test_vote_idempotency_quorum_failure_and_1s_cache():
    nodes = {
        "storage-1": _FakeStorageNode("storage-1"),
        "storage-2": _FakeStorageNode("storage-2"),
        "storage-3": _FakeStorageNode("storage-3"),
    }
    sc = quorum_mod.StorageClient(hosts=["storage-1", "storage-2", "storage-3"], node_name="api-1")
    sc._client = _FakeAsyncClient(nodes)  # type: ignore[assignment]

    now = [100.0]
    fake_redis = _FakeAsyncRedis(clock=lambda: now[0])
    cache = CacheClient(redis_client=fake_redis, node_name="api-1", enabled=True, ttl_s=10.0)
    cfg_path = _root / "config.yaml"
    opts = get_polls_config(cfg_path)["demo"]["options"]

    async def _scenario():
        assert await cache.warmup() is True
        r1 = await submit_vote(
            poll="demo",
            option=opts[0],
            voter="phone-1",
            vote_id="v-001",
            storage_client=sc,
            node_name="api-1",
            config_path=cfg_path,
        )
        assert r1["duplicate"] is False
        assert r1["acks"] == 3

        # Duplicate vote_id returns 200 duplicate=True and is not counted twice
        r_dup = await submit_vote(
            poll="demo",
            option=opts[1],
            voter="phone-1",
            vote_id="v-001",
            storage_client=sc,
            node_name="api-1",
            config_path=cfg_path,
        )
        assert r_dup["duplicate"] is True

        # Validation rejects unknown option / poll
        with pytest.raises(VoteValidationError):
            await submit_vote(
                poll="demo",
                option="NotAnOption",
                voter="p",
                vote_id="v-002",
                storage_client=sc,
                node_name="api-1",
                config_path=cfg_path,
            )

        # Quorum lost (2 of 3 storage down) -> QuorumNotMet without partial write
        nodes["storage-2"].alive = False
        nodes["storage-3"].alive = False
        with pytest.raises(quorum_mod.QuorumNotMet):
            await submit_vote(
                poll="demo",
                option=opts[1],
                voter="phone-2",
                vote_id="v-002",
                storage_client=sc,
                node_name="api-1",
                config_path=cfg_path,
            )
        assert "vote:demo:v-002" not in nodes["storage-1"].data

        # Recover quorum & retry v-002
        nodes["storage-2"].alive = True
        nodes["storage-3"].alive = True
        r2 = await submit_vote(
            poll="demo",
            option=opts[1],
            voter="phone-2",
            vote_id="v-002",
            storage_client=sc,
            node_name="api-1",
            config_path=cfg_path,
        )
        assert r2["duplicate"] is False

        # Poll results: MISS then HIT within 1s, then MISS after 1.1s
        res1, st1 = await compute_poll_results(
            "demo", storage_client=sc, cache_client=cache, node_name="api-1", config_path=cfg_path
        )
        assert st1 == "MISS"
        assert res1["total"] == 2
        assert res1["counts"][opts[0]] == 1
        assert res1["counts"][opts[1]] == 1

        # Cast a 3rd vote while cached: within 1s still returns HIT with cached total=2
        await submit_vote(
            poll="demo",
            option=opts[2],
            voter="phone-3",
            vote_id="v-003",
            storage_client=sc,
            node_name="api-1",
            config_path=cfg_path,
        )
        res2, st2 = await compute_poll_results(
            "demo", storage_client=sc, cache_client=cache, node_name="api-1", config_path=cfg_path
        )
        assert st2 == "HIT"
        assert res2["total"] == 2

        # Advance 1.1s -> cache expires -> total updates to 3
        now[0] += 1.1
        res3, st3 = await compute_poll_results(
            "demo", storage_client=sc, cache_client=cache, node_name="api-1", config_path=cfg_path
        )
        assert st3 == "MISS"
        assert res3["total"] == 3
        assert res3["counts"][opts[2]] == 1

    asyncio.run(_scenario())


def test_vote_integrity_tracker_pending_lost_duplicates_and_persistence(tmp_path: Path):
    stored_set: set[str] = set()
    log_file = tmp_path / "vote_intents.jsonl"

    async def _fake_fetch(_poll: str) -> tuple[set[str], int]:
        return set(stored_set), 3

    tracker = VoteIntegrityTracker(
        config_path=_root / "config.yaml",
        stored_ids_fetcher=_fake_fetch,
        log_path=log_file,
        default_retry_window_s=120.0,
    )

    async def _scenario():
        await tracker.record_intent("demo", "v1", now=1000.0)
        await tracker.record_intent("demo", "v1", now=1001.0)  # idempotent intent
        await tracker.record_intent("demo", "v2", now=1000.0)
        await tracker.record_duplicate("demo", "v1")
        stored_set.add("v1")

        # Within 120s retry window: v2 is pending, lost=0
        rep_pending = await tracker.get_integrity("demo", now=1050.0)
        assert rep_pending["intended"] == 2
        assert rep_pending["stored"] == 1
        assert rep_pending["pending"] == 1
        assert rep_pending["lost"] == 0
        assert rep_pending["duplicates_rejected"] == 1

        # After 120s retry window expires without v2 stored: v2 becomes lost
        rep_lost = await tracker.get_integrity("demo", now=1125.0)
        assert rep_lost["pending"] == 0
        assert rep_lost["lost"] == 1

        # Reload tracker from JSONL log
        reloaded = VoteIntegrityTracker(
            config_path=_root / "config.yaml",
            stored_ids_fetcher=_fake_fetch,
            log_path=log_file,
        )
        stored_set.add("v2")
        rep_done = await reloaded.get_integrity("demo", now=1130.0)
        assert rep_done["intended"] == 2
        assert rep_done["stored"] == 2
        assert rep_done["lost"] == 0
        assert rep_done["pending"] == 0
        assert rep_done["duplicates_rejected"] == 1

    asyncio.run(_scenario())
