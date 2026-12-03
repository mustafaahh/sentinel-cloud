#!/usr/bin/env python3
"""
Sentinel Cloud - Live WebSocket Listener (P08).

Connects to ws://localhost:9000/ws and prints events, node updates, and snapshots live.
Supports both the standard library (RFC 6455) and the 'websockets' package if installed.
"""

import argparse
import base64
import json
import os
from pathlib import Path
import socket
import sys
import time
import urllib.parse

_repo_root = str(Path(__file__).resolve().parent.parent)
if _repo_root not in sys.path:
    sys.path.insert(0, _repo_root)

from tools.auth import get_token  # noqa: E402


def format_and_print_message(raw_text: str):
    """Parses and pretty-prints incoming WebSocket JSON message."""
    try:
        data = json.loads(raw_text)
    except json.JSONDecodeError:
        print(f"[RAW] {raw_text}", flush=True)
        return

    msg_type = data.get("type")
    payload = data.get("payload", {})

    if msg_type == "snapshot":
        nodes = payload.get("nodes", [])
        events = payload.get("events", [])
        print(f"[SNAPSHOT] Received initial snapshot: {len(nodes)} nodes, {len(events)} events", flush=True)
        for n in nodes:
            print(f"  - Node {n.get('name')} ({n.get('zone')}): {n.get('state')}", flush=True)
    elif msg_type == "event":
        evt_type = payload.get("type", "unknown")
        node = payload.get("node", "none")
        severity = payload.get("severity", "info")
        msg = payload.get("message", "")
        ts = payload.get("ts", "")
        print(f"[EVENT] {evt_type} ({severity}) {node}: {msg}", flush=True)
    elif msg_type == "node":
        name = payload.get("name", "unknown")
        state = payload.get("state", "unknown")
        zone = payload.get("zone", "unknown")
        latency = payload.get("last_latency_ms", 0.0)
        print(f"[NODE] {name} ({zone}) -> {state} (latency: {latency}ms)", flush=True)
    elif msg_type == "ping":
        print(f"[PING] Heartbeat received", flush=True)
    else:
        print(f"[{msg_type.upper()}] {payload}", flush=True)


def listen_standard_socket(url: str):
    """Pure standard-library RFC 6455 WebSocket client."""
    parsed = urllib.parse.urlparse(url)
    host = parsed.hostname or "localhost"
    port = parsed.port or (443 if parsed.scheme == "wss" else 9000)
    path = parsed.path or "/ws"
    if parsed.query:
        path += "?" + parsed.query

    print(f"Connecting to {url}...", flush=True)
    sock = socket.create_connection((host, port), timeout=10)
    key = base64.b64encode(os.urandom(16)).decode("ascii")

    req = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n\r\n"
    )
    sock.sendall(req.encode("ascii"))

    # Read HTTP upgrade response
    resp = b""
    while b"\r\n\r\n" not in resp:
        chunk = sock.recv(1024)
        if not chunk:
            raise ConnectionError("Server closed connection during handshake")
        resp += chunk

    status_line = resp.split(b"\r\n")[0].decode("utf-8", errors="ignore")
    if "101" not in status_line:
        raise ConnectionError(f"WebSocket handshake failed: {status_line}")

    print(f"Connected to {url} (handshake 101 Switching Protocols)", flush=True)
    sock.settimeout(None)

    header_end = resp.find(b"\r\n\r\n") + 4
    buffer = bytearray(resp[header_end:])

    def read_exact(n):
        while len(buffer) < n:
            chunk = sock.recv(4096)
            if not chunk:
                raise ConnectionResetError("Connection closed by peer")
            buffer.extend(chunk)
        data = bytes(buffer[:n])
        del buffer[:n]
        return data

    def send_pong(payload=b""):
        mask = os.urandom(4)
        length = len(payload)
        header = bytearray([0x8A])
        header.append(0x80 | length)
        masked_payload = bytearray(payload)
        for i in range(len(masked_payload)):
            masked_payload[i] ^= mask[i % 4]
        sock.sendall(bytes(header) + mask + bytes(masked_payload))

    try:
        while True:
            b1, b2 = read_exact(2)
            fin = (b1 & 0x80) != 0
            opcode = b1 & 0x0F
            masked = (b2 & 0x80) != 0
            payload_len = b2 & 0x7F

            if payload_len == 126:
                payload_len = int.from_bytes(read_exact(2), "big")
            elif payload_len == 127:
                payload_len = int.from_bytes(read_exact(8), "big")

            if masked:
                mask_key = read_exact(4)
                raw_payload = bytearray(read_exact(payload_len))
                for i in range(len(raw_payload)):
                    raw_payload[i] ^= mask_key[i % 4]
                payload = bytes(raw_payload)
            else:
                payload = read_exact(payload_len)

            if opcode == 1:  # Text frame
                text = payload.decode("utf-8")
                format_and_print_message(text)
            elif opcode == 9:  # Ping frame
                send_pong(payload)
            elif opcode == 8:  # Close frame
                print("[CLOSE] Server requested close", flush=True)
                break
    except KeyboardInterrupt:
        print("\nExiting WebSocket listener...", flush=True)
    finally:
        sock.close()


def _ensure_ws_token(url: str, token: str | None = None, username: str | None = None, password: str | None = None) -> str:
    parsed = urllib.parse.urlparse(url)
    query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
    if "token" in query and query["token"][0]:
        return url
    resolved_token = token
    if not resolved_token:
        scheme = "https" if parsed.scheme == "wss" else "http"
        netloc = parsed.netloc or "localhost:9000"
        ctrl_url = f"{scheme}://{netloc}"
        resolved_token = get_token(
            controller_url=ctrl_url,
            username=username,
            password=password,
            role="viewer",
        )
    query["token"] = [resolved_token]
    new_query = urllib.parse.urlencode(query, doseq=True)
    return urllib.parse.urlunparse(parsed._replace(query=new_query))


def main():
    parser = argparse.ArgumentParser(description="Sentinel Live WebSocket Listener")
    parser.add_argument("--url", default="ws://localhost:9000/ws", help="WebSocket URL")
    parser.add_argument("--token", default=None, help="Optional pre-fetched JWT token")
    parser.add_argument("--username", default=None, help="Controller login username")
    parser.add_argument("--password", default=None, help="Controller login password")
    args = parser.parse_args()

    try:
        ws_url = _ensure_ws_token(
            args.url,
            token=args.token,
            username=args.username,
            password=args.password,
        )
        listen_standard_socket(ws_url)
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr, flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
