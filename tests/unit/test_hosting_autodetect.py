"""Unit tests for full-stack auto-detect zip hosting (without real Docker builds)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import io
from pathlib import Path
import sys
import tarfile
from typing import Any, Dict, Optional
import urllib.error
import zipfile

import pytest

_root = Path(__file__).resolve().parents[2]
for _p in (str(_root / "services" / "controller"), str(_root / "services" / "common")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import auth as auth_mod  # noqa: E402
import detector  # noqa: E402
from hosting import HostingManager  # noqa: E402
from hosting_detect import (  # noqa: E402
    build_project_context_tar,
    detect_project_stack,
    normalize_deploy_type,
    validate_and_extract_project_zip,
)
from hosting_utils import HostingError, parse_deploy_payload  # noqa: E402


@dataclass
class _StubNode:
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
        self.labels = dict(labels)
        self.status = "running"
        self.run_kwargs = dict(kwargs)
        self.attrs = {"NetworkSettings": {"Networks": {"sentinel-net": {}}}}

    def stop(self, timeout: int = 1) -> None:
        self.status = "exited"

    def remove(self, force: bool = True) -> None:
        self.status = "removed"

    def exec_run(self, cmd: str) -> Any:
        return type("ExecRes", (), {"exit_code": 0, "output": b"ok"})()


class _FakeDockerClient:
    def __init__(self) -> None:
        self.built_images: dict[str, bytes] = {}
        self.available_images: set[str] = {"nginx:alpine", "httpd:alpine"}
        self.removed_images: list[str] = []
        self.containers_map: dict[str, _FakeContainer] = {}
        self.run_calls: list[dict[str, Any]] = []
        self.containers_map["sentinel-gateway"] = _FakeContainer("sentinel-gateway", {}, {})

    @property
    def images(self):
        parent = self

        class _ImgMgr:
            def build(self, **kwargs):
                tag = kwargs["tag"]
                parent.built_images[tag] = kwargs["fileobj"].read()
                parent.available_images.add(tag)
                return object(), [{"stream": "Successfully built"}]

            def get(self, name: str):
                if name in parent.available_images:
                    return object()
                raise KeyError(name)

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


def _make_zip(entries: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for path, data in entries.items():
            zf.writestr(path, data)
    return buf.getvalue()


def _read_tar_member(tar_bytes: bytes, member_name: str) -> str:
    with tarfile.open(fileobj=io.BytesIO(tar_bytes), mode="r") as tf:
        f = tf.extractfile(member_name)
        assert f is not None, f"Missing {member_name} in tar"
        return f.read().decode("utf-8")


def test_project_zip_extraction_and_stack_detection():
    assert normalize_deploy_type(None) == "static"
    assert normalize_deploy_type("auto_detect") == "auto_detect"
    with pytest.raises(HostingError):
        normalize_deploy_type("invalid_mode")

    # Python + uvicorn/FastAPI inside single wrapper folder
    py_fast_zip = _make_zip({
        "myapi/requirements.txt": b"fastapi==0.115.0\nuvicorn==0.30.0\n",
        "myapi/main.py": b"from fastapi import FastAPI\napp = FastAPI()\n",
    })
    files_fast = validate_and_extract_project_zip(py_fast_zip)
    assert set(files_fast.keys()) == {"requirements.txt", "main.py"}
    stack, port, df_fast = detect_project_stack(files_fast)
    assert stack == "python"
    assert port == 8000
    assert df_fast is not None
    assert "FROM python:3.11-slim" in df_fast
    assert "pip install --no-cache-dir -r requirements.txt" in df_fast
    assert 'CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]' in df_fast

    tar_buf = build_project_context_tar(files_fast, df_fast)
    with tarfile.open(fileobj=tar_buf, mode="r") as tf:
        names = tf.getnames()
        assert "Dockerfile" in names
        assert "requirements.txt" in names
        assert "main.py" in names

    # Python + Flask app.py
    files_app = validate_and_extract_project_zip(_make_zip({
        "requirements.txt": b"flask==3.0.0\n",
        "app.py": b"print('ok')\n",
    }))
    stack_app, port_app, df_app = detect_project_stack(files_app)
    assert stack_app == "python"
    assert port_app == 8000
    assert df_app is not None
    assert 'CMD ["python", "app.py"]' in df_app

    # Node.js package.json
    files_node = validate_and_extract_project_zip(_make_zip({
        "package.json": b'{"name":"demo","scripts":{"start":"node server.js"}}',
        "server.js": b"console.log('hi');",
    }))
    stack_node, port_node, df_node = detect_project_stack(files_node)
    assert stack_node == "node"
    assert port_node == 3000
    assert df_node is not None
    assert "FROM node:18-alpine" in df_node
    assert "RUN npm install" in df_node
    assert 'CMD ["npm", "start"]' in df_node

    # Static fallback when neither requirements.txt nor package.json exists
    files_static = validate_and_extract_project_zip(_make_zip({
        "index.html": b"<h1>Static</h1>",
        "style.css": b"body{}",
    }))
    stack_st, port_st, df_st = detect_project_stack(files_static)
    assert stack_st == "static"
    assert port_st == 80
    assert df_st is None

    # Security checks still hold for project zips
    with pytest.raises(HostingError):
        validate_and_extract_project_zip(_make_zip({"../escape.py": b"x"}))
    with pytest.raises(HostingError):
        validate_and_extract_project_zip(_make_zip({"malware.exe": b"MZ"}))


def test_parse_deploy_payload_extracts_type():
    boundary = "----SentinelAutoBoundary"
    mp_body = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="name"\r\n\r\npy-app\r\n'
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="type"\r\n\r\nauto_detect\r\n'
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="proj.zip"\r\n'
        f"Content-Type: application/zip\r\n\r\n"
    ).encode("utf-8") + b"PKZIPDATA" + f"\r\n--{boundary}--\r\n".encode("utf-8")
    parsed = parse_deploy_payload(f"multipart/form-data; boundary={boundary}", mp_body)
    assert parsed["name"] == "py-app"
    assert parsed["type"] == "auto_detect"
    assert parsed["zip_bytes"] == b"PKZIPDATA"


def test_detector_checks_fullstack_app_ports(monkeypatch):
    seen_urls: list[str] = []

    class _Resp:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    def _fake_urlopen_ok(req, timeout=0.8):
        seen_urls.append(req.full_url)
        return _Resp()

    monkeypatch.setattr(detector.urllib.request, "urlopen", _fake_urlopen_ok)
    ok, ready, _ = detector.check_node_health("app-pyapp-1", role="app", port=8000)
    assert ok is True and ready is True
    assert seen_urls[-1] == "http://app-pyapp-1:8000/"

    def _fake_urlopen_404(req, timeout=0.8):
        raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, None)  # type: ignore[arg-type]

    monkeypatch.setattr(detector.urllib.request, "urlopen", _fake_urlopen_404)
    ok_404, ready_404, _ = detector.check_node_health("app-nodeapp-1", role="app", port=3000)
    assert ok_404 is True and ready_404 is True
    ok_static_404, _, _ = detector.check_node_health("app-static-1", role="app", port=80)
    assert ok_static_404 is False


def test_autodetect_deploy_limits_nginx_ports_and_healing(tmp_path: Path):
    nodes: dict[str, _StubNode] = {}
    events: list[dict[str, Any]] = []
    fake_docker = _FakeDockerClient()

    async def _fake_health(name: str) -> tuple[bool, bool, float]:
        c = fake_docker.containers_map.get(name)
        if c and c.status == "running":
            return True, True, 1.5
        return False, False, 1.5

    mgr = HostingManager(
        node_getter=lambda: nodes,
        node_factory=_StubNode,
        node_notifier=lambda _n: None,
        event_adder=lambda **kw: events.append(kw),
        docker_client_getter=lambda: fake_docker,
        health_checker=_fake_health,
        apps_store_path=tmp_path / "apps.json",
        apps_conf_dir=tmp_path / "apps",
        config_path=_root / "config.yaml",
        gateway_probe=lambda _name: asyncio.sleep(0, result=True),
    )

    async def _scenario():
        # 1. Python FastAPI app -> 1 replica, 512m, 0.5 cpu, port 8000
        py_zip = _make_zip({
            "requirements.txt": b"fastapi\nuvicorn\n",
            "main.py": b"from fastapi import FastAPI\napp = FastAPI()\n",
        })
        py_res = await mgr.deploy_app(name="py-api", replicas=3, autoscale=True, zip_bytes=py_zip, type="auto_detect")
        assert py_res["replicas"] == 1
        assert py_res["desired_replicas"] == 1
        assert py_res["autoscale"] is False
        assert py_res["stack"] == "python"
        assert py_res["port"] == 8000
        assert py_res["mem_limit_mb"] == 512
        assert py_res["cpu_limit"] == 0.5
        assert mgr.get_app_port("py-api") == 8000

        df_py = _read_tar_member(fake_docker.built_images["sentinel-app-py-api"], "Dockerfile")
        assert "FROM python:3.11-slim" in df_py
        assert "uvicorn main:app --host 0.0.0.0 --port 8000" in df_py.replace('", "', " ")

        py_run = fake_docker.run_calls[-1]
        assert py_run["mem_limit"] == "512m"
        assert py_run["nano_cpus"] == 500_000_000
        assert py_run["labels"]["sentinel.app_port"] == "8000"

        py_conf = (tmp_path / "apps" / "py-api.conf").read_text(encoding="utf-8")
        py_loc = (tmp_path / "apps" / "py-api.loc").read_text(encoding="utf-8")
        assert "server app-py-api-1:8000" in py_conf
        assert "server_name py-api.localhost;" in py_conf
        assert "location /apps/py-api/" in py_loc

        # Scaling/autoscale above 1 replica rejected for full-stack apps
        with pytest.raises(HostingError):
            await mgr.scale_app("py-api", 2)
        with pytest.raises(HostingError):
            await mgr.set_autoscale("py-api", True)

        # Self-healing preserves 1 replica, 512m, 0.5 CPU, and port 8000
        killed = await mgr.kill_replica("py-api")
        dead_name = killed["replica"]
        nodes[dead_name].state = "failed"
        healed = await mgr.recover_failed_replica(dead_name)
        assert healed is True
        healed_run = fake_docker.run_calls[-1]
        assert healed_run["mem_limit"] == "512m"
        assert healed_run["nano_cpus"] == 500_000_000
        py_conf_after = (tmp_path / "apps" / "py-api.conf").read_text(encoding="utf-8")
        assert "server app-py-api-2:8000" in py_conf_after

        # 2. Node.js app -> 1 replica, 512m, 0.5 cpu, port 3000
        node_zip = _make_zip({
            "package.json": b'{"name":"web","scripts":{"start":"node index.js"}}',
            "index.js": b"require('http').createServer((q,s)=>s.end('ok')).listen(3000);",
        })
        node_res = await mgr.deploy_app(name="node-web", replicas=4, zip_bytes=node_zip, type="auto_detect")
        assert node_res["replicas"] == 1
        assert node_res["stack"] == "node"
        assert node_res["port"] == 3000
        df_node = _read_tar_member(fake_docker.built_images["sentinel-app-node-web"], "Dockerfile")
        assert "FROM node:18-alpine" in df_node
        assert "npm install" in df_node
        assert 'CMD ["npm", "start"]' in df_node
        node_run = fake_docker.run_calls[-1]
        assert node_run["mem_limit"] == "512m"
        assert node_run["nano_cpus"] == 500_000_000
        node_conf = (tmp_path / "apps" / "node-web.conf").read_text(encoding="utf-8")
        assert "server app-node-web-1:3000" in node_conf

        # 3. Static fallback under auto_detect -> Nginx port 80
        st_zip = _make_zip({"index.html": b"<h1>Fallback Static</h1>"})
        st_res = await mgr.deploy_app(name="st-fallback", replicas=2, zip_bytes=st_zip, type="auto_detect")
        assert st_res["stack"] == "static"
        assert st_res["port"] == 80
        assert st_res["replicas"] == 2
        df_st = _read_tar_member(fake_docker.built_images["sentinel-app-st-fallback"], "Dockerfile")
        assert "FROM nginx:alpine" in df_st
        st_conf = (tmp_path / "apps" / "st-fallback.conf").read_text(encoding="utf-8")
        assert "server app-st-fallback-1:80" in st_conf

    asyncio.run(_scenario())


    # Static fallback rejects unsafe scripts
    with pytest.raises(HostingError):
        asyncio.run(mgr.deploy_app(name="badst", zip_bytes=_make_zip({"index.html": b"hi", "run.sh": b"sh"}), type="auto_detect"))

    # auto_detect rejects sample/image/missing zip
    with pytest.raises(HostingError):
        asyncio.run(mgr.deploy_app(name="badauto1", sample="hello", type="auto_detect"))
    with pytest.raises(HostingError):
        asyncio.run(mgr.deploy_app(name="badauto2", image="nginx:alpine", type="auto_detect"))
    with pytest.raises(HostingError):
        asyncio.run(mgr.deploy_app(name="badauto3", type="auto_detect"))

    # User-supplied Dockerfile is replaced by generated Dockerfile with no duplicate tar entries
    dup_df_zip = _make_zip({
        "Dockerfile": b"FROM alpine\n",
        "requirements.txt": b"fastapi\nuvicorn\n",
        "main.py": b"app = None\n",
    })
    files_df = validate_and_extract_project_zip(dup_df_zip)
    _, _, gen_df = detect_project_stack(files_df)
    assert gen_df is not None
    df_tar = build_project_context_tar(files_df, gen_df)
    with tarfile.open(fileobj=df_tar, mode="r") as tf:
        df_members = [m for m in tf.getmembers() if m.name.lower() == "dockerfile"]
        assert len(df_members) == 1
        assert "FROM python:3.11-slim" in tf.extractfile(df_members[0]).read().decode("utf-8")

    # startup_sync preserves persisted full-stack port (8000 / 3000) and Nginx upstream
    mgr2 = HostingManager(
        node_getter=lambda: nodes,
        node_factory=_StubNode,
        node_notifier=lambda _n: None,
        event_adder=lambda **kw: None,
        docker_client_getter=lambda: fake_docker,
        health_checker=_fake_health,
        apps_store_path=tmp_path / "apps.json",
        apps_conf_dir=tmp_path / "apps",
        config_path=_root / "config.yaml",
        gateway_probe=lambda _name: asyncio.sleep(0, result=True),
    )
    mgr2.startup_sync()
    assert mgr2.get_app_port("py-api") == 8000
    assert mgr2.get_app_port("node-web") == 3000
    assert "server app-py-api-2:8000" in (tmp_path / "apps" / "py-api.conf").read_text(encoding="utf-8")
    assert "server app-node-web-1:3000" in (tmp_path / "apps" / "node-web.conf").read_text(encoding="utf-8")


def test_post_apps_payload_and_route_auto_detect(tmp_path: Path, monkeypatch):
    fake_docker = _FakeDockerClient()
    test_nodes: dict[str, _StubNode] = {}

    async def _ok_health(_name: str) -> tuple[bool, bool, float]:
        return True, True, 1.0

    test_mgr = HostingManager(
        node_getter=lambda: test_nodes,
        node_factory=_StubNode,
        node_notifier=lambda _n: None,
        event_adder=lambda **kw: None,
        docker_client_getter=lambda: fake_docker,
        health_checker=_ok_health,
        apps_store_path=tmp_path / "apps.json",
        apps_conf_dir=tmp_path / "apps",
        config_path=_root / "config.yaml",
        gateway_probe=lambda _name: asyncio.sleep(0, result=True),
    )

    z = _make_zip({"requirements.txt": b"flask\n", "app.py": b"print('hi')\n"})
    boundary = "----SentinelUploadBoundary"
    mp_body = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="name"\r\n\r\nflask-demo\r\n'
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="type"\r\n\r\nauto_detect\r\n'
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="replicas"\r\n\r\n3\r\n'
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="flask.zip"\r\n'
        f"Content-Type: application/zip\r\n\r\n"
    ).encode("utf-8") + z + f"\r\n--{boundary}--\r\n".encode("utf-8")
    parsed = parse_deploy_payload(f"multipart/form-data; boundary={boundary}", mp_body)

    res = asyncio.run(
        test_mgr.deploy_app(
            name=parsed.get("name"),
            replicas=parsed.get("replicas"),
            zip_bytes=parsed.get("zip_bytes"),
            image=parsed.get("image"),
            sample=parsed.get("sample"),
            autoscale=bool(parsed.get("autoscale")),
            deploy_type=parsed.get("type"),
        )
    )
    assert res["name"] == "flask-demo"
    assert res["stack"] == "python"
    assert res["port"] == 8000
    assert res["replicas"] == 1
    assert res["mem_limit_mb"] == 512
    assert res["cpu_limit"] == 0.5
    assert "server app-flask-demo-1:8000" in (tmp_path / "apps" / "flask-demo.conf").read_text(encoding="utf-8")

    try:
        from fastapi.testclient import TestClient  # type: ignore
        import main as controller_main  # noqa: E402
    except ImportError:
        return

    monkeypatch.setenv("JWT_SECRET", "unit-test-secret-0123456789abcdef")
    op_hdr = {"Authorization": f"Bearer {auth_mod.login_user('operator', 'operator123')['access_token']}"}
    monkeypatch.setattr(controller_main, "hosting_manager", test_mgr)
    client = TestClient(controller_main.app, raise_server_exceptions=False)
    resp = client.post(
        "/api/apps",
        data={"name": "flask-http", "type": "auto_detect", "replicas": "3"},
        files={"file": ("flask.zip", z, "application/zip")},
        headers=op_hdr,
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["port"] == 8000
    assert resp.json()["replicas"] == 1
