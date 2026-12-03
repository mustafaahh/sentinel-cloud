"""Background chunk repair loop for Sentinel FS Master (P22)."""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any
from urllib.parse import quote

import httpx

from .cluster import refresh_servers_locked
from .store import FSMasterStore
from sentinel_common.service_auth import get_service_auth_headers

logger = logging.getLogger("fs_master.repair")


def _chunk_server_url(server: str, chunk_port: int, path: str) -> str:
    if server.startswith("http://") or server.startswith("https://"):
        return f"{server.rstrip('/')}{path}"
    if ":" in server:
        return f"http://{server}{path}"
    return f"http://{server}:{chunk_port}{path}"


def plan_repair_actions(
    store: FSMasterStore,
) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """Inspect committed chunks and plan single-hop repairs for under-replicated ones."""
    with store._lock:
        now = store._time_fn()
        conn = store._connect()
        try:
            if refresh_servers_locked(conn, now, store.heartbeat_timeout_s):
                conn.commit()

            srv_rows = conn.execute(
                "SELECT server, zone, used_bytes, chunk_ids FROM servers WHERE state = 'alive' ORDER BY server ASC"
            ).fetchall()
            alive_servers = [dict(r) for r in srv_rows]
            alive_map = {s["server"]: s for s in alive_servers}
            virtual_used = {s["server"]: int(s["used_bytes"]) for s in alive_servers}

            alive_holders: dict[str, list[str]] = {}
            for s in alive_servers:
                for cid in json.loads(s["chunk_ids"]):
                    alive_holders.setdefault(cid, []).append(s["server"])

            chunk_rows = conn.execute(
                """
                SELECT c.chunk_id, c.file_name, c.chunk_index, c.size_bytes
                FROM chunks c
                JOIN files f ON f.name = c.file_name
                WHERE f.status = 'complete'
                ORDER BY c.file_name ASC, c.chunk_index ASC
                """
            ).fetchall()

            actions: list[dict[str, Any]] = []
            under_ids: list[str] = []
            healthy_ids: list[str] = []

            for r in chunk_rows:
                cid = r["chunk_id"]
                holders = sorted(alive_holders.get(cid, []))
                if len(holders) >= store.replication:
                    healthy_ids.append(cid)
                    continue

                under_ids.append(cid)
                if not holders:
                    continue

                holder_set = set(holders)
                holder_zones = {alive_map[h]["zone"] for h in holders if h in alive_map}
                candidates = [s for s in alive_servers if s["server"] not in holder_set]
                if not candidates:
                    continue

                missing_zone = [s for s in candidates if s["zone"] not in holder_zones]
                pool = missing_zone or candidates
                target = min(pool, key=lambda s: (virtual_used.get(s["server"], 0), s["server"]))
                virtual_used[target["server"]] = virtual_used.get(target["server"], 0) + int(
                    r["size_bytes"]
                )

                source = holders[int(r["chunk_index"]) % len(holders)]
                actions.append(
                    {
                        "chunk_id": cid,
                        "file_name": r["file_name"],
                        "size_bytes": int(r["size_bytes"]),
                        "source": source,
                        "target": target["server"],
                        "target_zone": target["zone"],
                        "current_replicas": len(holders),
                    }
                )

            return actions, under_ids, healthy_ids
        finally:
            conn.close()


class ChunkRepairManager:
    """Runs periodic chunk repair cycles with bounded concurrency and controller events."""

    def __init__(
        self,
        store: FSMasterStore,
        controller_url: str = "http://controller:9000",
        chunk_port: int = 7200,
        max_concurrent: int = 2,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.store = store
        self.controller_url = controller_url.rstrip("/")
        self.chunk_port = chunk_port
        self.max_concurrent = max_concurrent
        self._client = client
        self._reported_under: set[str] = set()
        self._in_flight: set[str] = set()

    async def _emit_event(
        self,
        event_type: str,
        severity: str,
        node: str | None,
        message: str,
        data: dict[str, Any],
        http_client: httpx.AsyncClient,
    ) -> None:
        if not self.controller_url:
            return
        payload = {
            "type": event_type,
            "severity": severity,
            "node": node,
            "message": message,
            "data": data,
        }
        try:
            await http_client.post(
                f"{self.controller_url}/api/events/ingest",
                json=payload,
                headers=get_service_auth_headers("fs-master"),
            )
        except Exception as exc:
            logger.debug("Failed to emit %s event to controller: %s", event_type, exc)

    async def _replicate_one(
        self,
        action: dict[str, Any],
        sem: asyncio.Semaphore,
        http_client: httpx.AsyncClient,
    ) -> bool:
        cid = action["chunk_id"]
        source = action["source"]
        target = action["target"]
        if cid in self._in_flight:
            return False

        self._in_flight.add(cid)
        try:
            async with sem:
                url = _chunk_server_url(
                    source, self.chunk_port, f"/chunk/{quote(cid, safe='')}/replicate"
                )
                resp = await http_client.post(url, json={"to": target})
                if resp.status_code != 200:
                    logger.warning(
                        "Repair replicate %s (%s -> %s) returned HTTP %s: %s",
                        cid,
                        source,
                        target,
                        resp.status_code,
                        resp.text,
                    )
                    return False

            updated_locs = self.store.record_replicated_chunk(
                cid, target, int(action["size_bytes"])
            )
            if len(updated_locs) >= self.store.replication:
                self._reported_under.discard(cid)
            await self._emit_event(
                "chunk_repaired",
                "info",
                target,
                f"Repaired chunk {cid} from {source} to {target}",
                {
                    "chunk_id": cid,
                    "file_name": action["file_name"],
                    "source": source,
                    "target": target,
                    "locations": updated_locs,
                },
                http_client,
            )
            return True
        except Exception as exc:
            logger.warning("Repair replicate %s (%s -> %s) failed: %s", cid, source, target, exc)
            return False
        finally:
            self._in_flight.discard(cid)

    async def step(self) -> dict[str, Any]:
        """Run one repair check-and-copy pass."""
        actions, under_ids, healthy_ids = plan_repair_actions(self.store)

        own_client = self._client is None
        http_client = self._client or httpx.AsyncClient(timeout=httpx.Timeout(10.0, connect=2.0))
        try:
            for cid in under_ids:
                if cid not in self._reported_under:
                    self._reported_under.add(cid)
                    await self._emit_event(
                        "chunk_under_replicated",
                        "warning",
                        None,
                        f"Chunk {cid} is under-replicated (target {self.store.replication})",
                        {"chunk_id": cid},
                        http_client,
                    )

            for cid in healthy_ids:
                if cid in self._reported_under:
                    self._reported_under.discard(cid)
                    await self._emit_event(
                        "chunk_repaired",
                        "info",
                        None,
                        f"Chunk {cid} returned to full replication",
                        {"chunk_id": cid},
                        http_client,
                    )

            repaired = 0
            if actions:
                sem = asyncio.Semaphore(self.max_concurrent)
                results = await asyncio.gather(
                    *(self._replicate_one(act, sem, http_client) for act in actions)
                )
                repaired = sum(1 for ok in results if ok)

            return {
                "under_replicated": len(under_ids),
                "planned": len(actions),
                "repaired": repaired,
            }
        finally:
            if own_client:
                await http_client.aclose()
