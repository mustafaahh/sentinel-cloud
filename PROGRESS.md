# Sentinel Cloud - Progress & Milestones

## Milestone 1: Controller and Self-Healing

### What Was Built
- **API Replication & Enhancements**: Replaced the single API service with three replicas (`api-1`, `api-2`, `api-3`) using YAML anchors. Added readiness delay (2 seconds), `/whoami` endpoint, and `X-Node` response header. Added managed labels `sentinel.managed=true`, `sentinel.role=api`, and `sentinel.zone=<zone>`.
- **Dynamic Gateway**: Configured Nginx with an upstream `api_pool` including `/etc/nginx/generated/upstreams.conf`. Configured failover proxying with `proxy_next_upstream error timeout http_502 http_503`, connect timeout 1s, and read timeout 5s.
- **Autonomous Controller**: Implemented in `services/controller` using FastAPI and Python `docker` SDK:
  - Dynamically discovers API servers via `sentinel.managed=true` label.
  - Health monitor polls `GET http://<name>:8000/health` every second with 0.8s timeout.
  - Pure failure detector state machine (`starting` -> `healthy` -> `suspect` -> `failed`).
  - Automated recovery workflow: rewrites `upstreams.conf` safely via temp file + atomic rename, reloads Nginx, removes dead container, launches replacement (`api-4`, `api-5`, etc.) in the same zone, waits for readiness, re-adds to upstreams, reloads Nginx, and records `node_replaced` event with detection and recovery timing.
  - Cluster size watcher ensures at least 3 nodes are always healthy or starting.
  - Endpoints: `GET /health`, `GET /nodes`, `GET /events`, `POST /nodes/{name}/kill`.
- **Live Frontend**: Updated React dashboard to poll controller every second. Displays "Sentinel Cloud - System Status: OK" when all healthy, "Degraded" when unhealthy, or "Controller offline". Shows node status cards with color codes (green, amber, red, blue) and the latest 10 events.
- **Unit & Proof Tests**:
  - `tests/test_failure_detector.py` and `tests/test_upstreams.py` unit tests with pytest.
  - `tools/kill_test.py` proof tool sending 10 req/s for 40s with kill at second 10.

### Files Changed / Added
- `contracts.md`: Appended M1 contracts section.
- `docker-compose.yml`: Reconfigured API to replicas `api-1`, `api-2`, `api-3`, added `controller` service, mounted gateway generated directory and Docker socket, added memory caps.
- `api/main.py`: Updated `/health` with node and readiness delay, added `/whoami`, added `X-Node` middleware.
- `gateway/nginx.conf`: Configured upstream `api_pool` including generated upstreams file and failover proxy settings.
- `gateway/Dockerfile`: Prepared generated config directory and copied default upstreams.
- `gateway/generated/upstreams.conf`: Initial upstream list.
- `services/controller/detector.py`: Pure failure detector state machine.
- `services/controller/upstreams.py`: Atomic upstreams configuration writer.
- `services/controller/main.py`: Controller service with monitoring, self-healing, and API endpoints.
- `services/controller/requirements.txt`: Controller Python dependencies.
- `services/controller/Dockerfile`: Controller container specification.
- `frontend/src/App.jsx`: Status page with live polling, node cards, and events log.
- `tests/test_failure_detector.py`: Pytest suite for failure detector state transitions.
- `tests/test_upstreams.py`: Pytest suite for atomic upstreams writer.
- `tools/kill_test.py`: 40-second proof script testing resilience under load during container kill.

### How to Test
1. **Unit Tests**:
   ```bash
   python -m pytest -v
   ```
2. **Build and Run the Cluster**:
   ```bash
   docker compose up -d --build
   ```
3. **Verify Gateway Routing & Header Cycling**:
   ```bash
   # Request multiple times to see X-Node rotate between api-1, api-2, api-3
   curl -i http://localhost:8080/api/whoami
   ```
4. **Verify Health Endpoint (M0 Contract)**:
   ```bash
   curl http://localhost:8080/api/health
   ```
5. **Run Self-Healing Proof Test**:
   ```bash
   python tools/kill_test.py
   ```
6. **Verify Frontend**:
   Open http://localhost:3000 to observe live node status and event stream.

### Known Issues
- None.
