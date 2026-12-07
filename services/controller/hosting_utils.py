"""Validation, static zip inspection, tar context builder, and payload parser (P31)."""

from __future__ import annotations

from email.parser import BytesParser
from email.policy import default as email_default_policy
import io
import json
from pathlib import Path
import re
import tarfile
from typing import Any, Callable, Mapping, Optional
from urllib.parse import parse_qs
import zipfile

APP_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9-]{2,20}$")

STATIC_EXTENSIONS = frozenset({
    ".html", ".htm", ".css", ".js", ".mjs", ".json", ".xml", ".txt", ".md",
    ".svg", ".png", ".jpg", ".jpeg", ".gif", ".ico", ".webp", ".avif",
    ".woff", ".woff2", ".ttf", ".otf", ".eot", ".webmanifest", ".map",
})

EXECUTABLE_EXTENSIONS = frozenset({
    ".sh", ".bash", ".zsh", ".fish", ".py", ".pyc", ".pyo", ".exe", ".bat",
    ".cmd", ".ps1", ".psm1", ".php", ".phtml", ".pl", ".pm", ".rb", ".cgi",
    ".dll", ".so", ".dylib", ".bin", ".elf", ".jar", ".war", ".ear", ".msi",
    ".vbs", ".vbe", ".scr", ".pif", ".hta", ".com", ".wasm", ".apk", ".deb", ".rpm",
})

MAX_UNCOMPRESSED_BYTES = 50 * 1024 * 1024
MAX_ARCHIVE_FILES = 500


class HostingError(Exception):
    """Domain error carrying an HTTP status code for app hosting operations."""

    def __init__(self, status_code: int, detail: str) -> None:
        self.status_code = int(status_code)
        self.detail = str(detail)
        super().__init__(self.detail)


def validate_app_name(name: Optional[str]) -> str:
    """Validate app name against ^[a-z][a-z0-9-]{2,20}$."""
    if name is not None and not isinstance(name, str):
        raise HostingError(
            400,
            "Invalid app name: must match ^[a-z][a-z0-9-]{2,20}$ (3-21 lowercase chars, digits, or hyphens)",
        )
    cleaned = (name or "").strip()
    if not APP_NAME_PATTERN.fullmatch(cleaned):
        raise HostingError(
            400,
            "Invalid app name: must match ^[a-z][a-z0-9-]{2,20}$ (3-21 lowercase chars, digits, or hyphens)",
        )
    return cleaned


def _unwrap_single_root(files: dict[str, bytes]) -> dict[str, bytes]:
    """Strip a single wrapping top-level folder (e.g. hello/index.html -> index.html)."""
    if not files or any("/" not in path for path in files):
        return files
    roots = {path.split("/", 1)[0] for path in files}
    if len(roots) != 1:
        return files
    prefix = next(iter(roots)) + "/"
    stripped = {path[len(prefix):]: content for path, content in files.items()}
    if any(not k for k in stripped) or len(stripped) != len(files):
        return files
    return stripped


def _validate_static_entry(rel_path: str, ext: str) -> None:
    if ext in EXECUTABLE_EXTENSIONS:
        raise HostingError(400, f"Executable file type not allowed: {rel_path}")
    if not ext or ext not in STATIC_EXTENSIONS:
        raise HostingError(400, f"Only static files are accepted (rejected {rel_path})")


def extract_zip_entries(
    zip_bytes: bytes,
    *,
    max_zip_mb: int = 10,
    max_files: int = MAX_ARCHIVE_FILES,
    max_uncompressed_bytes: int = MAX_UNCOMPRESSED_BYTES,
    entry_validator: Optional[Callable[[str, str], None]] = None,
    empty_detail: str = "Zip archive contains no files",
) -> dict[str, bytes]:
    """Safely validate and extract a zip archive into normalized {rel_path: bytes}."""
    max_bytes = int(max_zip_mb) * 1024 * 1024
    if not zip_bytes:
        raise HostingError(400, "Uploaded zip archive is empty")
    if len(zip_bytes) > max_bytes:
        raise HostingError(413, f"Zip archive exceeds {max_zip_mb} MB limit")

    try:
        zf_ctx = zipfile.ZipFile(io.BytesIO(zip_bytes), mode="r")
    except zipfile.BadZipFile as exc:
        raise HostingError(400, "Invalid zip archive") from exc

    extracted: dict[str, bytes] = {}
    total_uncompressed = 0

    with zf_ctx as zf:
        for info in zf.infolist():
            mode = (info.external_attr >> 16) & 0o170000
            if mode == 0o120000:
                raise HostingError(400, f"Symlinks are not allowed in site zip: {info.filename}")
            if "\x00" in info.filename:
                raise HostingError(400, "Null byte in archive path is not allowed")

            norm_name = info.filename.replace("\\", "/")
            if norm_name.startswith("/") or (len(norm_name) >= 2 and norm_name[1] == ":"):
                raise HostingError(400, f"Absolute path not allowed in zip: {info.filename}")

            raw_parts = norm_name.split("/")
            if any(part == ".." for part in raw_parts):
                raise HostingError(400, f"Path traversal '..' not allowed in zip: {info.filename}")
            if info.is_dir():
                continue

            clean_parts = [p for p in raw_parts if p and p != "."]
            if not clean_parts or clean_parts[0] == "__MACOSX" or clean_parts[-1] == ".DS_Store":
                continue

            rel_path = "/".join(clean_parts)
            ext = Path(clean_parts[-1]).suffix.lower()
            if entry_validator is not None:
                entry_validator(rel_path, ext)

            if len(extracted) >= max_files:
                raise HostingError(400, f"Zip archive exceeds maximum file count ({max_files})")
            if total_uncompressed + max(0, int(info.file_size)) > max_uncompressed_bytes:
                raise HostingError(400, "Uncompressed zip content exceeds safety limit")

            data = zf.read(info)
            total_uncompressed += len(data)
            if total_uncompressed > max_uncompressed_bytes:
                raise HostingError(400, "Uncompressed zip content exceeds safety limit")
            extracted[rel_path] = data

    if not extracted:
        raise HostingError(400, empty_detail)
    return _unwrap_single_root(extracted)


def validate_and_extract_static_zip(
    zip_bytes: bytes,
    max_zip_mb: int = 10,
    max_files: int = MAX_ARCHIVE_FILES,
    max_uncompressed_bytes: int = MAX_UNCOMPRESSED_BYTES,
) -> dict[str, bytes]:
    """Validate static site zip archive and return normalized {rel_path: bytes}."""
    return extract_zip_entries(
        zip_bytes,
        max_zip_mb=max_zip_mb,
        max_files=max_files,
        max_uncompressed_bytes=max_uncompressed_bytes,
        entry_validator=_validate_static_entry,
        empty_detail="Zip archive contains no static files",
    )


def write_files_to_tar(tf: tarfile.TarFile, files: dict[str, bytes], *, prefix: str = "") -> None:
    """Write normalized files and intermediate directory entries into an open TarFile."""
    seen_dirs: set[str] = set()
    for rel_path, content in sorted(files.items()):
        archive_path = f"{prefix}{rel_path}"
        parent = str(Path(archive_path).parent).replace("\\", "/")
        while parent and parent != "." and parent not in seen_dirs:
            seen_dirs.add(parent)
            dir_info = tarfile.TarInfo(parent)
            dir_info.type = tarfile.DIRTYPE
            dir_info.mode = 0o755
            tf.addfile(dir_info)
            parent = str(Path(parent).parent).replace("\\", "/")

        f_info = tarfile.TarInfo(archive_path)
        f_info.size = len(content)
        f_info.mode = 0o644
        tf.addfile(f_info, io.BytesIO(content))


def build_nginx_context_tar(files: dict[str, bytes]) -> io.BytesIO:
    """Create an in-memory tar build context from nginx:alpine with static site files."""
    dockerfile_bytes = (
        "FROM nginx:alpine\n"
        "RUN rm -rf /usr/share/nginx/html/*\n"
        "COPY site/ /usr/share/nginx/html/\n"
    ).encode("utf-8")

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        df_info = tarfile.TarInfo("Dockerfile")
        df_info.size = len(dockerfile_bytes)
        df_info.mode = 0o644
        tf.addfile(df_info, io.BytesIO(dockerfile_bytes))
        write_files_to_tar(tf, files, prefix="site/")

    buf.seek(0)
    return buf


SAMPLE_SITE_CATALOG: dict[str, dict[str, str]] = {
    "hello": {"name": "hello", "title": "Hello Sentinel", "desc": "Multi-zone static landing card"},
    "portfolio": {"name": "portfolio", "title": "Developer Portfolio", "desc": "Responsive project showcase"},
    "countdown": {"name": "countdown", "title": "Launch Countdown", "desc": "Real-time release countdown timer"},
    "vote": {"name": "vote", "title": "Live Vote App", "desc": "Zero-loss quorum mobile voting UI"},
    "arena": {"name": "arena", "title": "Attack Arena App", "desc": "Mobile cyber defense arena UI"},
}


def resolve_sample_sites_dir() -> Optional[Path]:
    """Locate bundled sample static sites directory inside Docker or repo."""
    here = Path(__file__).resolve()
    candidates = [
        Path("/app/sites"),
        Path("/app/services/sites"),
        here.parent / "sites",
    ]
    if len(here.parents) > 2:
        candidates.append(here.parents[2] / "services" / "sites")
    if len(here.parents) > 1:
        candidates.append(here.parents[1] / "sites")
    return next((p for p in candidates if p.is_dir()), None)


def list_sample_sites() -> list[dict[str, str]]:
    """Return available bundled sample sites."""
    base = resolve_sample_sites_dir()
    out: list[dict[str, str]] = []
    for key, meta in SAMPLE_SITE_CATALOG.items():
        available = bool(base is not None and (base / key).is_dir())
        out.append({**meta, "available": "true" if available else "false"})
    return out


def zip_sample_site(sample_name: str) -> bytes:
    """Package one bundled sample site (hello/portfolio/countdown) into static zip bytes."""
    clean = str(sample_name or "").strip().lower()
    if clean not in SAMPLE_SITE_CATALOG:
        raise HostingError(400, f"Unknown sample site '{sample_name}'. Available: {', '.join(SAMPLE_SITE_CATALOG)}")
    base = resolve_sample_sites_dir()
    if base is None or not (base / clean).is_dir():
        raise HostingError(500, f"Sample site '{clean}' assets not found on controller")
    site_dir = base / clean
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for file_path in sorted(site_dir.rglob("*")):
            if file_path.is_file():
                zf.write(file_path, arcname=file_path.relative_to(site_dir).as_posix())
    return buf.getvalue()


def parse_deploy_payload(
    content_type: str,
    raw_body: bytes,
    query_params: Optional[Mapping[str, str]] = None,
) -> dict[str, Any]:
    """Parse POST /api/apps payload from JSON, form-urlencoded, or multipart/form-data."""
    qp = dict(query_params or {})
    ct_low = (content_type or "").lower()
    result: dict[str, Any] = {
        "name": qp.get("name"),
        "replicas": qp.get("replicas"),
        "image": qp.get("image"),
        "sample": qp.get("sample"),
        "autoscale": qp.get("autoscale"),
        "type": qp.get("type"),
        "zip_bytes": None,
    }

    if "multipart/form-data" in ct_low:
        header_bytes = f"Content-Type: {content_type}\r\nMIME-Version: 1.0\r\n\r\n".encode("utf-8")
        msg = BytesParser(policy=email_default_policy).parsebytes(header_bytes + raw_body)
        if not msg.is_multipart():
            raise HostingError(400, "Invalid multipart/form-data payload")
        for part in msg.iter_parts():
            field_name = (part.get_param("name", header="content-disposition") or "").strip()
            filename = part.get_filename()
            payload = part.get_payload(decode=True)
            if payload is None:
                raw_part = part.get_payload()
                payload = raw_part.encode("utf-8") if isinstance(raw_part, str) else b""

            if filename or field_name in ("file", "zip", "archive", "bundle"):
                if result["zip_bytes"] is None and (payload or filename):
                    result["zip_bytes"] = payload
            elif field_name in ("name", "replicas", "image", "sample", "autoscale", "type"):
                val = payload.decode("utf-8", errors="replace").strip()
                if val:
                    result[field_name] = val
        return result

    if "application/x-www-form-urlencoded" in ct_low:
        parsed = parse_qs(raw_body.decode("utf-8", errors="replace"), keep_blank_values=False)
        for key in ("name", "replicas", "image", "sample", "autoscale", "type"):
            if key in parsed and parsed[key]:
                result[key] = parsed[key][0].strip()
        return result

    if raw_body.strip():
        try:
            body_json = json.loads(raw_body.decode("utf-8"))
        except Exception as exc:
            raise HostingError(400, "Invalid JSON request body") from exc
        if not isinstance(body_json, dict):
            raise HostingError(400, "Request body must be a JSON object")
        for key in ("name", "replicas", "image", "sample", "autoscale", "type"):
            if key in body_json and body_json[key] is not None:
                result[key] = body_json[key]
    return result
