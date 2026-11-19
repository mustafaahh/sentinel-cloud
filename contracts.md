# Sentinel Cloud - Frozen Contracts (M0)

## Services (Docker Compose)
- api (FastAPI, port 8000): health endpoint GET /health returns {"status":"ok"}
- gateway (Nginx, port 8080): proxies /api/ to api:8000
- frontend (React/Vite, port 3000): displays "Sentinel Cloud - System Status: OK"

## Network
- All services on one Docker network sentinel-net
- api exposed internally only; gateway and frontend exposed to host

## M0 Demo Goal
docker compose up -> visit http://localhost:3000 -> see status page -> visit http://localhost:8080/api/health -> see {"status":"ok"}


# M1 contracts

## Services & Ports
- api-1, api-2, api-3 (FastAPI, internal port 8000, mem_limit 128m):
  - GET /health: returns {"status":"ok", "node": "<name>", "ready": <bool>} (ready is false for first 2s)
  - GET /whoami: returns {"node": "<name>", "zone": "<zone>"}
  - Response Header: X-Node with the node name
- gateway (Nginx, container_name sentinel-gateway, port 8080:8080, mem_limit 64m):
  - Upstream api_pool includes /etc/nginx/generated/upstreams.conf
  - Proxies /api/ to http://api_pool/ with proxy_next_upstream error timeout http_502 http_503, connect timeout 1s, read timeout 5s
- controller (FastAPI, container_name controller, port 9000:9000, mem_limit 192m):
  - GET /health: returns {"status":"ok"}
  - GET /nodes: returns list of nodes with name, zone, state, last_latency_ms, consecutive_failures
  - GET /events?limit=50: returns list of events (node_suspect, node_failed, node_replaced)
  - POST /nodes/{name}/kill: stops target container
- frontend (React/Vite, port 3000:3000):
  - Displays "Sentinel Cloud - System Status: OK" when all healthy, "Degraded" when any unhealthy, "Controller offline" if controller unreachable
  - Displays node cards (green healthy, amber suspect, red failed, blue starting) and last 10 events

## Labels & Discovery
- Managed API nodes labeled with:
  - sentinel.managed=true
  - sentinel.role=api
  - sentinel.zone=<zone> (e.g. zone-a, zone-b, zone-c)

## Network
- All services join sentinel-net
