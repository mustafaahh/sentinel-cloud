"""Live integration & DONE WHEN test for P31 one-click website hosting."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import zipfile

import httpx
import pytest

_root = Path(__file__).resolve().parents[2]
if str(_root) not in sys.path:
    sys.path.insert(0, str(_root))

from tools.auth import get_token  # noqa: E402

CTRL_URL = os.environ.get("CONTROLLER_URL", "http://localhost:9000").rstrip("/")
GW_URL = os.environ.get("GATEWAY_URL", "http://localhost:8080").rstrip("/")


def _live_stack_available() -> bool:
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
        if not {"controller", "sentinel-gateway"}.issubset(names):
            return False
        r = httpx.get(f"{CTRL_URL}/health", timeout=2.0)
        return r.status_code == 200
    except Exception:
        return False


def _zip_site_dir(site_dir: Path) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for file_path in sorted(site_dir.rglob("*")):
            if file_path.is_file():
                zf.write(file_path, arcname=file_path.relative_to(site_dir).as_posix())
    return buf.getvalue()


def _zip_single_file(path: str, data: bytes) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(path, data)
    return buf.getvalue()


@pytest.mark.skipif(
    not _live_stack_available(),
    reason="Live controller and sentinel-gateway containers are not running",
)
def test_hosting_end_to_end_deploy_heal_scale_and_delete():
    token = get_token(CTRL_URL, role="operator")
    headers = {"Authorization": f"Bearer {token}"}

    with httpx.Client(base_url=CTRL_URL, timeout=30.0) as ctrl, httpx.Client(timeout=5.0) as gw:
        # Clean up leftovers if any
        ctrl.delete("/api/apps/hello", headers=headers)

        # 1. Safety limits rejected live
        r_bad_img = ctrl.post("/api/apps", json={"name": "badimg", "image": "ubuntu:latest"}, headers=headers)
        assert r_bad_img.status_code == 400

        r_bad_exec = ctrl.post(
            "/api/apps",
            data={"name": "badzip"},
            files={"file": ("evil.zip", _zip_single_file("run.sh", b"#!/bin/sh\necho pwn"), "application/zip")},
            headers=headers,
        )
        assert r_bad_exec.status_code == 400

        r_bad_trav = ctrl.post(
            "/api/apps",
            data={"name": "badtrav"},
            files={"file": ("trav.zip", _zip_single_file("../evil.html", b"<h1>x</h1>"), "application/zip")},
            headers=headers,
        )
        assert r_bad_trav.status_code == 400

        # 2. Deploy sample 'hello' static site
        hello_zip = _zip_site_dir(_root / "services" / "sites" / "hello")
        try:
            r_deploy = ctrl.post(
                "/api/apps",
                data={"name": "hello", "replicas": "3"},
                files={"file": ("hello.zip", hello_zip, "application/zip")},
                headers=headers,
            )
            assert r_deploy.status_code == 200, r_deploy.text
            app_info = r_deploy.json()
            assert app_info["name"] == "hello"
            assert app_info["replicas"] == 3
            assert app_info["healthy_replicas"] == 3
            assert app_info["path_url"].endswith("/apps/hello/")
            assert app_info["host_url"] == "http://hello.localhost:8080"

            containers = app_info["containers"]
            initial_names = {c["name"] for c in containers}
            assert len(initial_names) == 3
            assert {c["zone"] for c in containers} == {"zone-a", "zone-b", "zone-c"}

            # Verify container hardening & limits via docker inspect
            for cname in initial_names:
                insp = json.loads(
                    subprocess.run(["docker", "inspect", cname], capture_output=True, text=True, check=True).stdout
                )[0]
                hc = insp["HostConfig"]
                assert hc["Memory"] == 64 * 1024 * 1024
                assert hc["NanoCpus"] == 250_000_000
                assert hc["Privileged"] is False
                assert not hc.get("Binds")
                assert not hc.get("PortBindings")
                labels = insp["Config"]["Labels"]
                assert labels["sentinel.managed"] == "true"
                assert labels["sentinel.role"] == "app"
                assert labels["sentinel.app"] == "hello"

            # 3. Public links open cleanly (both /apps/hello/ and hello.localhost host routing)
            r_path = gw.get(f"{GW_URL}/apps/hello/")
            assert r_path.status_code == 200
            assert "Hello from Sentinel Cloud" in r_path.text

            r_css = gw.get(f"{GW_URL}/apps/hello/style.css")
            assert r_css.status_code == 200
            assert "--violet" in r_css.text

            r_host = gw.get(f"{GW_URL}/", headers={"Host": "hello.localhost:8080"})
            assert r_host.status_code == 200
            assert "Hello from Sentinel Cloud" in r_host.text

            # 4. Kill one replica -> site stays up -> new replica heals automatically
            r_kill = ctrl.post("/api/apps/hello/kill-replica", headers=headers)
            assert r_kill.status_code == 200, r_kill.text
            killed_name = r_kill.json()["replica"]

            healed = False
            deadline = time.time() + 25.0
            while time.time() < deadline:
                r_live = gw.get(f"{GW_URL}/apps/hello/")
                assert r_live.status_code == 200, f"Site went down during healing: {r_live.status_code}"

                cur = ctrl.get("/api/apps/hello", headers=headers).json()
                cur_names = {c["name"] for c in cur["containers"]}
                if (
                    killed_name not in cur_names
                    and cur["healthy_replicas"] == 3
                    and len(cur_names) == 3
                    and cur_names != initial_names
                ):
                    healed = True
                    break
                time.sleep(0.5)

            assert healed, f"Replica {killed_name} did not self-heal within timeout"

            evts = ctrl.get("/api/events?limit=50", headers=headers).json()
            evt_types = {e["type"] for e in evts}
            assert {"app_deployed", "app_replica_failed", "app_healed"}.issubset(evt_types), evt_types

            r_list = ctrl.get("/api/apps", headers=headers)
            assert r_list.status_code == 200
            assert any(a["name"] == "hello" for a in r_list.json())

            r_host_healed = gw.get(f"{GW_URL}/", headers={"Host": "hello.localhost:8080"})
            assert r_host_healed.status_code == 200
            assert "Hello from Sentinel Cloud" in r_host_healed.text

            # 5. Scale down to 2 and back to 3
            r_s2 = ctrl.post("/api/apps/hello/scale", json={"replicas": 2}, headers=headers)
            assert r_s2.status_code == 200 and r_s2.json()["replicas"] == 2
            assert gw.get(f"{GW_URL}/apps/hello/").status_code == 200

            r_s3 = ctrl.post("/api/apps/hello/scale", json={"replicas": 3}, headers=headers)
            assert r_s3.status_code == 200 and r_s3.json()["replicas"] == 3
            assert r_s3.json()["healthy_replicas"] == 3
            assert gw.get(f"{GW_URL}/apps/hello/").status_code == 200

        finally:
            # 6. Delete app removes everything
            r_del = ctrl.delete("/api/apps/hello", headers=headers)
            assert r_del.status_code == 200, r_del.text
            assert ctrl.get("/api/apps/hello", headers=headers).status_code == 404
            assert not (_root / "gateway" / "generated" / "apps" / "hello.conf").exists()
            assert not (_root / "gateway" / "generated" / "apps" / "hello.loc").exists()

            ps_out = subprocess.run(
                ["docker", "ps", "-a", "--filter", "label=sentinel.app=hello", "--format", "{{.Names}}"],
                capture_output=True,
                text=True,
                check=True,
            ).stdout.strip()
            assert ps_out == "", f"Leftover containers found: {ps_out}"

            img_out = subprocess.run(
                ["docker", "images", "-q", "sentinel-app-hello"],
                capture_output=True,
                text=True,
                check=True,
            ).stdout.strip()
            assert img_out == "", f"Leftover image found: {img_out}"
