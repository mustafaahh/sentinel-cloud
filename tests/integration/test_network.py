"""Integration test proving Docker network isolation between gateway and storage (P29)."""

from __future__ import annotations

import json
import shutil
import subprocess
import pytest


def _docker_available_and_running() -> bool:
    if shutil.which("docker") is None:
        return False
    try:
        res = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if res.returncode != 0:
            return False
        names = set(res.stdout.splitlines())
        return {"sentinel-gateway", "storage-1", "api-1"}.issubset(names)
    except Exception:
        return False


def _inspect_networks(container: str) -> dict[str, dict]:
    res = subprocess.run(
        ["docker", "inspect", container],
        capture_output=True,
        text=True,
        check=True,
        timeout=5,
    )
    info = json.loads(res.stdout)[0]
    return info.get("NetworkSettings", {}).get("Networks", {})


@pytest.mark.skipif(
    not _docker_available_and_running(),
    reason="Docker containers sentinel-gateway, storage-1, api-1 are not running",
)
def test_gateway_cannot_reach_storage_1():
    """Verify gateway sits only on sentinel-net and cannot reach storage-1 by name or IP."""
    gw_nets = _inspect_networks("sentinel-gateway")
    st_nets = _inspect_networks("storage-1")

    assert "sentinel-net" in gw_nets
    assert "sentinel_data" not in gw_nets
    assert "sentinel_data" in st_nets
    assert "sentinel-net" not in st_nets

    storage_ip = st_nets["sentinel_data"].get("IPAddress", "")
    assert storage_ip, "Expected storage-1 to have an IP on sentinel_data"

    # 1. Hostname lookup/HTTP from sentinel-gateway -> storage-1:7000 must fail
    by_name = subprocess.run(
        [
            "docker",
            "exec",
            "sentinel-gateway",
            "sh",
            "-c",
            "wget -T 2 -qO- http://storage-1:7000/health",
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert by_name.returncode != 0, f"Gateway unexpectedly reached storage-1 by name: {by_name.stdout}"

    # 2. Direct IP connect from sentinel-gateway -> storage-1 IP:7000 must fail
    by_ip = subprocess.run(
        [
            "docker",
            "exec",
            "sentinel-gateway",
            "sh",
            "-c",
            f"wget -T 2 -qO- http://{storage_ip}:7000/health",
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert by_ip.returncode != 0, f"Gateway unexpectedly reached storage-1 by IP {storage_ip}: {by_ip.stdout}"

    # 3. Positive control: api-1 (dual-homed) CAN reach storage-1:7000/health
    from_api = subprocess.run(
        [
            "docker",
            "exec",
            "api-1",
            "python",
            "-c",
            "import urllib.request; print(urllib.request.urlopen('http://storage-1:7000/health', timeout=2).read().decode())",
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert from_api.returncode == 0, from_api.stderr
    assert "healthy" in from_api.stdout
