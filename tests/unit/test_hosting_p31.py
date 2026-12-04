"""Unit tests for P31 one-click website hosting (validation, zip safety, Nginx, Docker, RBAC, healing)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import io
import json
from pathlib import Path
import sys
import tarfile
from typing import Any, Dict, List, Optional
import zipfile

import pytest

_root = Path(__file__).resolve().parents[2]
for _p in (str(_root / "services" / "controller"), str(_root / "services" / "common")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from sentinel_common.config import get_hosting_config  # noqa: E402
import auth as auth_mod  # noqa: E402
import detector  # noqa: E402
from hosting import HostingManager  # noqa: E402
from hosting_nginx import remove_app_nginx_conf, write_app_nginx_conf  # noqa: E402
from hosting_utils import (  # noqa: E402
    HostingError,
    build_nginx_context_tar,
    parse_deploy_payload,
    validate_and_extract_static_zip,
    validate_app_name,
)


@dataclass
class _DummyNode:
    name: str
    zone: str
    state: str = "starting"
    role: str = "app"
    last_latency_ms: float = 1.0
    consecutive_failures: int = 0
    first_failure_time: Optional[float] = None
    kill_time: Optional[float] = None
    failed_time: Optional[float] = None
    app_name: Optional[str] = None


class _FakeContainer:
    def __init__(self, name: str, labels: Dict[str, str], kwargs: Dict[str, Any]) -> None:
        self.name = name
        self.id = f"id_{name}"
        self.labels = dict(labels)
        self.status = "running"
        self.run_kwargs = dict(kwargs)
        self.attrs = {"NetworkSettings": {"Networks": {"sentinel-net": {}}}}
        self.stopped = False
        self.removed = False

    def stop(self, timeout: int = 1) -> None:
        self.stopped = True
        self.status = "exited"

    def remove(self, force: bool = True) -> None:
        self.removed = True

    def exec_run(self, cmd: str) -> Any:
        return type("ExecRes", (), {"exit_code": 0, "output": b"ok"})()


class _FakeDockerClient:
    def __init__(self) -> None:
        self.built_images: dict[str, bytes] = {}
        self.removed_images: list[str] = []
        self.pulled_images: list[str] = []
        self.available_images: set[str] = {"nginx:alpine", "httpd:alpine"}
        self.containers_map: dict[str, _FakeContainer] = {}
        self.run_calls: list[dict[str, Any]] = []
        self.gw_exec_cmds: list[str] = []

        gw = _FakeContainer("sentinel-gateway", {}, {})
        gw.exec_run = self._gw_exec  # type: ignore[method-assign]
        self.containers_map["sentinel-gateway"] = gw

    def _gw_exec(self, cmd: str) -> Any:
        self.gw_exec_cmds.append(cmd)
        return type("ExecRes", (), {"exit_code": 0, "output": b"ok"})()

    @property
    def images(self):
        parent = self

        class _ImgMgr:
            def build(self, **kwargs):
                tag = kwargs["tag"]
                data = kwargs["fileobj"].read()
                parent.built_images[tag] = data
                parent.available_images.add(tag)
                return object(), [{"stream": "Successfully built"}]

            def get(self, name: str):
                if name in parent.available_images:
                    return object()
                raise KeyError(name)

            def pull(self, name: str):
                parent.pulled_images.append(name)
                parent.available_images.add(name)
                return object()

            def remove(self, image: str, force: bool = True):
                parent.removed_images.append(image)
                parent.available_images.discard(image)

        return _ImgMgr()

    @property
    def containers(self):
        parent = self

        class _CtrMgr:
            def get(self, name: str):
                if name in parent.containers_map:
                    return parent.containers_map[name]
                raise KeyError(name)

            def list(self, all: bool = True, filters=None):
                res = [c for n, c in parent.containers_map.items() if n != "sentinel-gateway"]
                if filters and "label" in filters:
                    lbl = filters["label"]
                    if "=" in lbl:
                        k, v = lbl.split("=", 1)
                        res = [c for c in res if c.labels.get(k) == v]
                return res

            def run(self, **kwargs):
                parent.run_calls.append(kwargs)
                c = _FakeContainer(kwargs["name"], kwargs.get("labels", {}), kwargs)
                parent.containers_map[kwargs["name"]] = c
                return c

        return _CtrMgr()


def _make_zip(entries: dict[str, bytes], symlink: Optional[str] = None) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for path, data in entries.items():
            zf.writestr(path, data)
        if symlink:
            zi = zipfile.ZipInfo(symlink)
            zi.create_system = 3
            zi.external_attr = (0o120777 << 16)
            zf.writestr(zi, "/etc/passwd")
    return buf.getvalue()


def test_sample_sites_and_config():
    cfg = get_hosting_config(_root / "config.yaml")
    assert cfg["max_apps"] == 5
    assert cfg["default_replicas"] == 3
    assert cfg["max_replicas"] == 6
    assert cfg["max_zip_mb"] == 10
    assert cfg["app_mem_mb"] == 64
    assert "nginx:alpine" in cfg["allowed_images"]

    for site in ("hello", "portfolio", "countdown"):
        sdir = _root / "services" / "sites" / site
        html = (sdir / "index.html").read_text(encoding="utf-8")
        css = (sdir / "style.css").read_text(encoding="utf-8")
        assert 'href="style.css"' in html
        assert len(css.strip()) > 20


def test_app_name_and_zip_validation_safety():
    assert validate_app_name("hello") == "hello"
    assert validate_app_name("my-site-01") == "my-site-01"
    for bad in ("", "ab", "Hello", "1app", "bad_name", "a" * 22, "bad/app", 123):
        with pytest.raises(HostingError):
            validate_app_name(bad)  # type: ignore[arg-type]

    # Single-folder unwrap + static files accepted
    z_ok = _make_zip({"hello/index.html": b"<h1>Hi</h1>", "hello/style.css": b"body{}"})
    files = validate_and_extract_static_zip(z_ok)
    assert set(files.keys()) == {"index.html", "style.css"}

    tar_buf = build_nginx_context_tar(files)
    with tarfile.open(fileobj=tar_buf, mode="r") as tf:
        names = tf.getnames()
        assert "Dockerfile" in names
        assert "site/index.html" in names
        assert "site/style.css" in names

    # Size > 10MB rejected with 413
    with pytest.raises(HostingError) as exc_big:
        validate_and_extract_static_zip(b"x" * (10 * 1024 * 1024 + 1), max_zip_mb=10)
    assert exc_big.value.status_code == 413

    # Path traversal, absolute paths, symlinks, executables, extensionless rejected
    for bad_path in ("../secret.html", "sub/../../evil.css", "/etc/passwd.txt", "C:/evil.html"):
        with pytest.raises(HostingError):
            validate_and_extract_static_zip(_make_zip({bad_path: b"x"}))

    with pytest.raises(HostingError):
        validate_and_extract_static_zip(_make_zip({"index.html": b"hi"}, symlink="link.html"))

    for bad_file in ("run.sh", "payload.py", "bin.exe", "shell.php", "Makefile"):
        with pytest.raises(HostingError):
            validate_and_extract_static_zip(_make_zip({bad_file: b"echo 1"}))


def test_parse_deploy_payload_variants():
    boundary = "----SentinelBoundary"
    mp_body = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="name"\r\n\r\nhello\r\n'
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="replicas"\r\n\r\n4\r\n'
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="site.zip"\r\n'
        f"Content-Type: application/zip\r\n\r\n"
    ).encode("utf-8") + b"PKZIPDATA" + f"\r\n--{boundary}--\r\n".encode("utf-8")
    parsed = parse_deploy_payload(f"multipart/form-data; boundary={boundary}", mp_body)
    assert parsed["name"] == "hello"
    assert parsed["replicas"] == "4"
    assert parsed["zip_bytes"] == b"PKZIPDATA"

    parsed_json = parse_deploy_payload(
        "application/json",
        json.dumps({"name": "demo", "replicas": 2, "image": "nginx:alpine"}).encode("utf-8"),
    )
    assert parsed_json["name"] == "demo"
    assert parsed_json["replicas"] == 2
    assert parsed_json["image"] == "nginx:alpine"


def test_nginx_app_conf_and_app_health_check(tmp_path: Path, monkeypatch):
    conf_p, loc_p = write_app_nginx_conf("my-site", ["app-my-site-1", "app-my-site-2"], apps_dir=tmp_path)
    conf_txt = conf_p.read_text(encoding="utf-8")
    loc_txt = loc_p.read_text(encoding="utf-8")
    assert "upstream app_my_site" in conf_txt
    assert "server app-my-site-1:80" in conf_txt
    assert "server_name my-site.localhost;" in conf_txt
    assert "listen 8080;" in conf_txt
    assert "location /apps/my-site/" in loc_txt
    assert "proxy_pass http://app_my_site/;" in loc_txt

    remove_app_nginx_conf("my-site", apps_dir=tmp_path)
    assert not conf_p.exists() and not loc_p.exists()

    class _Resp:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    seen_urls: list[str] = []

    def _fake_urlopen(req, timeout=0.8):
        seen_urls.append(req.full_url)
        return _Resp()

    monkeypatch.setattr(detector.urllib.request, "urlopen", _fake_urlopen)
    ok, ready, _ = detector.check_node_health("app-hello-1", role="app")
    assert ok is True and ready is True
    assert seen_urls == ["http://app-hello-1:80/"]


def test_hosting_manager_deploy_scale_heal_limits_and_delete(tmp_path: Path):
    nodes: dict[str, _DummyNode] = {}
    events: list[dict[str, Any]] = []
    node_updates: list[tuple[str, str, bool]] = []
    fake_docker = _FakeDockerClient()

    def _on_node_update(n: Any) -> None:
        has_healed = any(e["event_type"] == "app_healed" for e in events)
        node_updates.append((n.name, n.state, has_healed))

    async def _fake_health(name: str) -> tuple[bool, bool, float]:
        c = fake_docker.containers_map.get(name)
        if c and c.status == "running":
            return True, True, 1.5
        return False, False, 1.5

    mgr = HostingManager(
        node_getter=lambda: nodes,
        node_factory=_DummyNode,
        node_notifier=_on_node_update,
        event_adder=lambda **kw: events.append(kw),
        docker_client_getter=lambda: fake_docker,
        health_checker=_fake_health,
        apps_store_path=tmp_path / "apps.json",
        apps_conf_dir=tmp_path / "apps",
        config_path=_root / "config.yaml",
        gateway_probe=lambda _name: asyncio.sleep(0, result=True),
    )

    async def _scenario():
        hello_zip = _make_zip({
            "index.html": (_root / "services" / "sites" / "hello" / "index.html").read_bytes(),
            "style.css": (_root / "services" / "sites" / "hello" / "style.css").read_bytes(),
        })
        res = await mgr.deploy_app(name="hello", zip_bytes=hello_zip)
        assert res["name"] == "hello"
        assert res["replicas"] == 3
        assert res["healthy_replicas"] == 3
        assert res["host_url"] == "http://hello.localhost:8080"
        assert res["path_url"] == "http://localhost:8080/apps/hello/"
        assert "sentinel-app-hello" in fake_docker.built_images
        assert any(e["event_type"] == "app_deployed" for e in events)

        zones = [c["zone"] for c in res["containers"]]
        assert set(zones) == {"zone-a", "zone-b", "zone-c"}

        for call in fake_docker.run_calls:
            assert call["mem_limit"] == "64m"
            assert call["nano_cpus"] == 250_000_000
            assert call["privileged"] is False
            assert "volumes" not in call
            assert "ports" not in call
            assert call["network"] == "sentinel-net"
            assert call["labels"]["sentinel.managed"] == "true"
            assert call["labels"]["sentinel.role"] == "app"
            assert call["labels"]["sentinel.app"] == "hello"

        assert (tmp_path / "apps" / "hello.conf").is_file()
        assert (tmp_path / "apps" / "hello.loc").is_file()
        assert "nginx -s reload" in fake_docker.gw_exec_cmds

        # Disallowed image and invalid replicas rejected
        with pytest.raises(HostingError):
            await mgr.deploy_app(name="badimg", image="ubuntu:latest")
        with pytest.raises(HostingError):
            await mgr.deploy_app(name="toomany", image="nginx:alpine", replicas=7)
        with pytest.raises(HostingError):
            await mgr.deploy_app(name="hello", image="nginx:alpine")  # duplicate 409

        # Scale up to 4 and back down to 3
        scaled = await mgr.scale_app("hello", 4)
        assert scaled["desired_replicas"] == 4 and scaled["replicas"] == 4
        scaled_down = await mgr.scale_app("hello", 3)
        assert scaled_down["desired_replicas"] == 3 and scaled_down["replicas"] == 3

        # Kill one replica -> failure detector -> self-healing
        killed = await mgr.kill_replica("hello")
        dead_name = killed["replica"]
        assert fake_docker.containers_map[dead_name].status == "exited"
        nodes[dead_name].state = "failed"
        healed = await mgr.recover_failed_replica(dead_name)
        assert healed is True
        assert dead_name not in nodes
        app_now = mgr.get_app("hello")
        assert app_now["replicas"] == 3
        assert app_now["healthy_replicas"] == 3
        healed_evts = [e for e in events if e["event_type"] == "app_healed"]
        assert healed_evts
        new_replica_name = healed_evts[-1]["data"]["new_replica"]
        assert f"server {new_replica_name}:80" in (tmp_path / "apps" / "hello.conf").read_text(encoding="utf-8")
        assert (new_replica_name, "healthy", True) in node_updates
        assert not mgr.is_app_locked("hello")

        # Max 5 apps limit
        for idx in range(2, 6):
            await mgr.deploy_app(name=f"site-{idx}", image="nginx:alpine", replicas=1)
        with pytest.raises(HostingError):
            await mgr.deploy_app(name="site-6", image="nginx:alpine", replicas=1)

        # Delete zip app removes containers, nginx files, and built image
        deleted = await mgr.delete_app("hello")
        assert deleted["status"] == "deleted"
        assert not (tmp_path / "apps" / "hello.conf").exists()
        assert not (tmp_path / "apps" / "hello.loc").exists()
        assert "sentinel-app-hello" in fake_docker.removed_images

        # Delete image app does NOT remove shared nginx:alpine base image
        await mgr.delete_app("site-2")
        assert "nginx:alpine" not in fake_docker.removed_images

    asyncio.run(_scenario())


def test_apps_rbac_and_lifecycle_with_controller_app_or_auth(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("JWT_SECRET", "unit-test-secret-0123456789abcdef")

    viewer_hdr = {"Authorization": f"Bearer {auth_mod.login_user('viewer', 'viewer123')['access_token']}"}
    op_hdr = {"Authorization": f"Bearer {auth_mod.login_user('operator', 'operator123')['access_token']}"}
    admin_hdr = {"Authorization": f"Bearer {auth_mod.login_user('admin', 'admin123')['access_token']}"}

    # Verify RBAC contract directly via controller auth helpers
    with pytest.raises(auth_mod.HTTPException) as exc_unauth:
        auth_mod.authorize_headers({}, min_role="viewer")
    assert exc_unauth.value.status_code == 401

    assert auth_mod.authorize_headers(viewer_hdr, min_role="viewer").role == "viewer"
    with pytest.raises(auth_mod.HTTPException) as exc_v_op:
        auth_mod.authorize_headers(viewer_hdr, min_role="operator")
    assert exc_v_op.value.status_code == 403

    assert auth_mod.authorize_headers(op_hdr, min_role="operator").role == "operator"
    assert auth_mod.authorize_headers(admin_hdr, min_role="operator").role == "admin"

    # If fastapi + docker are available (e.g. inside controller image), test HTTP routes end-to-end
    try:
        from fastapi.testclient import TestClient  # type: ignore
        import main as controller_main  # noqa: E402
    except ImportError:
        return

    fake_docker = _FakeDockerClient()
    test_nodes: dict[str, _DummyNode] = {}
    test_events: list[dict[str, Any]] = []

    async def _fake_health(name: str) -> tuple[bool, bool, float]:
        return True, True, 1.0

    test_mgr = HostingManager(
        node_getter=lambda: test_nodes,
        node_factory=_DummyNode,
        node_notifier=lambda n: None,
        event_adder=lambda **kw: test_events.append(kw),
        docker_client_getter=lambda: fake_docker,
        health_checker=_fake_health,
        apps_store_path=tmp_path / "apps.json",
        apps_conf_dir=tmp_path / "apps",
        config_path=_root / "config.yaml",
        gateway_probe=lambda _name: asyncio.sleep(0, result=True),
    )
    monkeypatch.setattr(controller_main, "hosting_manager", test_mgr)
    client = TestClient(controller_main.app, raise_server_exceptions=False)

    assert client.get("/api/apps").status_code == 401
    assert client.post("/api/apps", json={"name": "demo", "image": "nginx:alpine"}).status_code == 401
    assert client.get("/api/apps", headers=viewer_hdr).status_code == 200
    assert client.post("/api/apps", json={"name": "demo", "image": "nginx:alpine"}, headers=viewer_hdr).status_code == 403
    assert client.delete("/api/apps/demo", headers=viewer_hdr).status_code == 403

    z = _make_zip({"index.html": b"<h1>OK</h1>", "style.css": b"h1{color:red}"})
    r_dep = client.post(
        "/api/apps",
        data={"name": "op-site", "replicas": "2"},
        files={"file": ("site.zip", z, "application/zip")},
        headers=op_hdr,
    )
    assert r_dep.status_code == 200, r_dep.text
    assert r_dep.json()["replicas"] == 2
    assert len(client.get("/api/apps", headers=viewer_hdr).json()) == 1
    assert client.get("/api/apps/op-site", headers=viewer_hdr).json()["name"] == "op-site"

    r_scale = client.post("/api/apps/op-site/scale", json={"replicas": 3}, headers=op_hdr)
    assert r_scale.status_code == 200 and r_scale.json()["replicas"] == 3

    r_kill = client.post("/api/apps/op-site/kill-replica", headers=op_hdr)
    assert r_kill.status_code == 200 and r_kill.json()["status"] == "killed"

    r_adm = client.post("/api/apps", json={"name": "adm-site", "replicas": 1, "image": "nginx:alpine"}, headers=admin_hdr)
    assert r_adm.status_code == 200, r_adm.text
    assert client.delete("/api/apps/op-site", headers=op_hdr).status_code == 200
    assert client.delete("/api/apps/adm-site", headers=admin_hdr).status_code == 200
    assert client.get("/api/apps/op-site", headers=viewer_hdr).status_code == 404
