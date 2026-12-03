# Sentinel Cloud (M0)

Minimal Docker Compose project implementing the Milestone 0 (M0) frozen contracts.

## Architecture & Services

| Service | Technology | Port (Host : Container) | Description |
|---|---|---|---|
| **api** | FastAPI | `8000` (internal only) | Health check endpoint returning `{"status":"ok"}` |
| **gateway** | Nginx | `8080:8080` | Reverse proxy forwarding `/api/` to `api:8000` |
| **frontend** | React (Vite) | `3000:3000` | Displays "Sentinel Cloud - System Status: OK" |

All services communicate over the private Docker network `sentinel-net`. The `api` service is accessible only within the network, while `gateway` and `frontend` are published to the host.

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) (with Docker Compose support)

## Getting Started

1. **Start all services**:
   ```bash
   docker compose up --build
   ```
   *(Add `-d` if you want to run containers in detached mode)*

2. **Verify M0 Demo Goal**:
   - **Frontend Status Page**: Open [http://localhost:3000](http://localhost:3000) in your browser.
     You should see:
     ```text
     Sentinel Cloud - System Status: OK
     ```
   - **Gateway Proxied Health Endpoint**: Visit [http://localhost:8080/api/health](http://localhost:8080/api/health) or run:
     ```bash
     curl http://localhost:8080/api/health
     ```
     Response:
     ```json
     {"status":"ok"}
     ```

3. **Stop the services**:
   ```bash
   docker compose down
   ```

## Control-Plane Authentication (Demo Only)

The controller protects endpoints with JWT Bearer tokens (`POST /api/auth/login`) and records all non-GET requests to `/data/audit.log` (`GET /api/audit`, admin only). Set the `JWT_SECRET` environment variable in production (when unset, the controller logs a warning and falls back to a development default).

> **Warning — Demo Credentials Only:** The accounts in `config/users.yaml` (stored as PBKDF2-SHA256 hashes) are for local demonstration and testing only. Replace them and set a strong `JWT_SECRET` before any non-local deployment.

| Username | Password | Role | Access |
|---|---|---|---|
| `viewer` | `viewer123` | `viewer` | All `GET` endpoints (except `/api/audit`) and WebSocket `/ws?token=...` |
| `operator` | `operator123` | `operator` | Viewer access + chaos actions (`POST /api/chaos/*`), node kill, scale/operational actions |
| `admin` | `admin123` | `admin` | Operator access + configuration changes (`POST /api/config/*`), app management, audit log (`GET /api/audit`) |
