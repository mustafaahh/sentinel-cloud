"""Auto-detection and Dockerfile context builders for full-stack zip hosting."""

from __future__ import annotations

import io
from pathlib import Path
import tarfile
from typing import Optional

from hosting_utils import (
    EXECUTABLE_EXTENSIONS,
    MAX_ARCHIVE_FILES,
    MAX_UNCOMPRESSED_BYTES,
    HostingError,
    extract_zip_entries,
    write_files_to_tar,
)

FULLSTACK_STACKS = frozenset({"python", "node"})

BLOCKED_PROJECT_BINARY_EXTENSIONS = frozenset({
    ".exe", ".bat", ".cmd", ".ps1", ".psm1", ".dll", ".so", ".dylib",
    ".bin", ".elf", ".msi", ".vbs", ".vbe", ".scr", ".pif", ".hta",
    ".com", ".apk", ".deb", ".rpm",
})


def normalize_deploy_type(deploy_type: Optional[str]) -> str:
    """Validate and normalize POST /api/apps deploy type ('static' or 'auto_detect')."""
    if deploy_type is not None and not isinstance(deploy_type, str):
        raise HostingError(400, "type must be 'static' or 'auto_detect'")
    clean = (deploy_type or "static").strip().lower()
    if clean not in ("static", "auto_detect"):
        raise HostingError(400, f"Invalid deploy type '{deploy_type}'. Expected 'static' or 'auto_detect'")
    return clean


def _validate_project_entry(rel_path: str, ext: str) -> None:
    if ext in BLOCKED_PROJECT_BINARY_EXTENSIONS:
        raise HostingError(400, f"Binary executable file type not allowed: {rel_path}")


def validate_and_extract_project_zip(
    zip_bytes: bytes,
    max_zip_mb: int = 10,
    max_files: int = MAX_ARCHIVE_FILES,
    max_uncompressed_bytes: int = MAX_UNCOMPRESSED_BYTES,
) -> dict[str, bytes]:
    """Validate project zip archive for auto_detect hosting and return {rel_path: bytes}."""
    return extract_zip_entries(
        zip_bytes,
        max_zip_mb=max_zip_mb,
        max_files=max_files,
        max_uncompressed_bytes=max_uncompressed_bytes,
        entry_validator=_validate_project_entry,
        empty_detail="Zip archive contains no project files",
    )


def validate_static_fallback_files(files: dict[str, bytes]) -> None:
    """Ensure static fallback archives do not expose server/executable scripts."""
    for rel_path in files:
        ext = Path(rel_path).suffix.lower()
        if ext in EXECUTABLE_EXTENSIONS:
            raise HostingError(400, f"Executable file type not allowed in static fallback: {rel_path}")


def _python_cmd(files: dict[str, bytes]) -> str:
    has_app = "app.py" in files
    has_main = "main.py" in files
    req_lower = files["requirements.txt"].decode("utf-8", errors="ignore").lower()
    asgi_hint = "uvicorn" in req_lower or "fastapi" in req_lower
    if has_main and (not has_app or asgi_hint):
        return 'CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]'
    if has_app:
        return 'CMD ["python", "app.py"]'
    if asgi_hint:
        return 'CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]'
    return 'CMD ["python", "app.py"]'


def detect_project_stack(files: dict[str, bytes]) -> tuple[str, int, Optional[str]]:
    """Detect Python, Node, or static stack and generate the corresponding Dockerfile."""
    if "requirements.txt" in files:
        cmd = _python_cmd(files)
        dockerfile = (
            "FROM python:3.11-slim\n"
            "WORKDIR /app\n"
            "ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PORT=8000\n"
            "COPY requirements.txt .\n"
            "RUN pip install --no-cache-dir -r requirements.txt\n"
            "COPY . .\n"
            "EXPOSE 8000\n"
            f"{cmd}\n"
        )
        return "python", 8000, dockerfile

    if "package.json" in files:
        dockerfile = (
            "FROM node:18-alpine\n"
            "WORKDIR /app\n"
            "ENV PORT=3000\n"
            "COPY package*.json ./\n"
            "RUN npm install\n"
            "COPY . .\n"
            "EXPOSE 3000\n"
            'CMD ["npm", "start"]\n'
        )
        return "node", 3000, dockerfile

    return "static", 80, None


def build_project_context_tar(files: dict[str, bytes], dockerfile_text: str) -> io.BytesIO:
    """Create an in-memory Docker build context tar containing the generated Dockerfile and project files."""
    df_bytes = dockerfile_text.encode("utf-8")
    filtered = {k: v for k, v in files.items() if k.lower() != "dockerfile"}

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        df_info = tarfile.TarInfo("Dockerfile")
        df_info.size = len(df_bytes)
        df_info.mode = 0o644
        tf.addfile(df_info, io.BytesIO(df_bytes))
        write_files_to_tar(tf, filtered, prefix="")

    buf.seek(0)
    return buf
