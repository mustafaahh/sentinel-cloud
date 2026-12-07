# SENTINEL CLOUD: PROJECT BRIEF

## 1. What we are building
Sentinel Cloud is a small cloud platform that runs websites and keeps them alive. A controller watches every server, replaces dead ones, adds servers when traffic grows, keeps data in 3 replicas with quorum rules, runs a mini file system and batch jobs, enforces SLA targets, defends against attacks, and shows everything on a live dashboard. Showpieces: one-click website hosting, live vote with zero data loss, attack arena, predictive vs reactive autoscaling. 
Everything runs with Docker on one machine (laptop) and can later run on 2-3 machines.

## 2. Tech stack (do not change)
- Python 3.11, FastAPI, uvicorn, pydantic v2, httpx, prometheus_client, docker (Python SDK), pytest
- Nginx (gateway), Redis (cache), SQLite (storage nodes), Prometheus 
- Dashboard: React + Vite + plain CSS variables (no heavy UI library) 
- Docker Compose for the base system. The controller starts extra containers itself using the Docker SDK. 
- All Dockerfiles use the repo root as build context. 

## 3. Folder structure 
sentinel/ 
PROJECT_BRIEF.md, PROGRESS.md, README.md, config.yaml, docker-compose.yml 
gateway/ (nginx.conf, generated/upstreams.conf, generated/apps/) 
services/ 
common/sentinel_common/ (models, events, config, logging) 
api/app/ (the demo web service, many copies) 
controller/app/ (the manager, hosting.py, hosting_detect.py, demo_reset.py) 
storage/app/ (replicated key-value node, 3 copies) 
fs_master/app/, fs_chunk/app/ (Sentinel FS) 
batch_master/app/, batch_worker/app/ (MapReduce) 
sites/ (hello, portfolio, countdown, vote, arena sample websites for hosting) 
dashboard/ (React app) 
tools/ (loadgen, attack scripts, seed_check, chaos helpers, vote_bots, screens.mjs) 
tests/ (unit, integration, chaos) 
experiments/ (runner, results, graphs) 
docs/ 

## 4. Names and ports (fixed) 
- Gateway container: sentinel-gateway, public port 8080 -> container 80 
- API containers: api-1, api-2, ... internal port 8000 
- Controller container: controller, port 9000 
- Storage nodes: storage-1, storage-2, storage-3, internal port 7000 
- FS master: fs-master 7100. Chunk servers: chunk-1 ... chunk-6, port 7200 
- Batch master: batch-master 7300. Workers: worker-1 ... worker-4, port 7310 
- Redis: redis 6379. Prometheus: prometheus 9090. Dashboard: dashboard 3000 
- Docker networks: sentinel_edge (gateway, api, controller, dashboard) and sentinel_data (api, controller, storage, fs, batch, redis) 
- Zones: zone-a, zone-b, zone-c, assigned round robin to every node 
- Every managed container has labels: sentinel.managed=true, sentinel.role=<api|storage|chunk|worker|app>, sentinel.zone=<zone> 
- Hosted app containers: app-<name>-<i>, internal port 80 (or 8000 Python / 3000 Node for auto-detect full-stack apps), label sentinel.app=<name>, routed at http://<name>.localhost:8080 and http://localhost:8080/apps/<name>/ 

## 5. Node states 
starting, healthy, suspect, failed, replacing, draining 

## 6. Event format (used everywhere) 
Fields: id, ts (ISO time), type, severity (info, warning, critical), node (or null), message (plain English), data (object). 
Example types: node_suspect, node_failed, node_replaced, scale_up, scale_down, partition_started, sla_violation, attack_blocked.

## 7. Service contracts 
(Each task that adds an endpoint MUST append it here. Never rename an existing one.) 
API service (port 8000): 
- GET /health -> status, node, ready, uptime_s 
- GET /whoami -> node, zone, time. Every response also has header X-Node 
- GET /work?ms=100 -> burns CPU for ms milliseconds 
- GET /metrics -> Prometheus text 
- GET/POST /chaos -> read or set delay_ms, drop_pct, cpu_burn 
- PUT /kv/{key} body value -> acks, nodes_answered, quorum_met, served_by (503 if quorum not met)
- GET /kv/{key} -> value, version, ts, acks, nodes_answered, quorum_met, served_by (503 if quorum not met); sets X-Cache header (HIT, MISS, BYPASS, DISABLED)
- GET /cache/stats -> per-node cache stats (node, enabled, ttl_s, hits, misses, bypass, hit_ratio, hit_ratio_pct, redis_up)
- POST /vote body {poll, option, voter, vote_id} -> idempotent quorum vote under vote:<poll>:<vote_id> returning status, duplicate, poll, option, voter, vote_id, key, acks, nodes_answered, quorum_met, served_by (503 if quorum not met)
- GET /poll/{poll}/results -> poll, question, options, counts, total, acks, nodes_answered, quorum_met, stale, served_by (cached 1s in Redis with X-Cache header; 503 if quorum not met)
- GET/POST /arena/attack/{type} -> Attack Arena endpoint for flood, bruteforce, oversize, and injection going through existing defences (X-Player header, 50/s per-player fairness limit)
Controller (port 9000): 
- GET /api/nodes, GET /api/nodes/{name}, POST /api/nodes/{name}/kill 
- GET /events?limit=100, POST /api/events/ingest, WebSocket /ws (pushes every event and node change) 
- POST /api/chaos/{action} -> apply chaos action: kill_api, kill_storage, kill_chunk, kill_worker, kill_cache, corrupt_chunk, delay, drop, cpu_stress, spike, attack_wave, noisy_neighbor, oom_demo, recover_all, partition_storage, heal_partition
- GET /api/chaos/active -> list active chaos faults with seconds remaining
- POST /api/events/acknowledge -> acknowledge one or all open incidents (operator or admin)
- POST /api/demo/reset -> clear faults, heal partitions, restart stopped containers, and reset incident/lab counters (operator or admin)
- POST /api/reset -> full presentation demo reset: clear all active chaos faults and partitions, restore API replicas to default (3), reset consistency checker, clear votes and arena data, restart missing/stopped containers to healthy, clear acknowledged/open incidents, and publish demo_reset event (admin only)
- GET /api/metrics/summary -> latest aggregated metrics summary (rps, error_rate, p50, p95, p99, cpu_percent, healthy_nodes)
- GET /api/metrics/history?seconds=120 -> list of metrics summary points for the given past seconds (max 600)
- GET /api/config/autoscale -> read autoscale configuration (thresholds, windows, cooldown, mode, limits, replicas)
- POST /api/config/autoscale -> update autoscale configuration and thresholds at runtime
- POST /api/scheduler/simulate -> simulate job scheduling (fifo, fair_share, bin_packing) returning schedule and metrics (makespan, average_wait, utilisation_pct)
- GET /api/scheduler/sample -> readymade sample workload of 20 jobs from 3 tenants
- GET /api/config/placement -> get placement strategy (spread / binpack) and max nodes per zone
- POST /api/config/placement -> update placement strategy and max nodes per zone at runtime
- GET /api/autoscale/forecast -> returns the last 60 seconds of actual and forecast values (rps, cpu, ema_rps, slope_rps, forecast_rps, predicted_cpu)
- GET /api/config/storage -> read storage quorum configuration (n, w, r, mode)
- POST /api/config/storage -> update storage quorum configuration at runtime
- GET /api/partition -> get active storage network partition state and groups
- POST /api/checker/record -> record a /kv operation (op, key, value, version, ok, ts_start, ts_end, node, cached)
- GET /api/checker/report -> analyze recorded operations and storage nodes for stale reads, lost writes, conflicts, and failed ops
- POST /api/checker/reset -> clear recorded consistency checker operations and conflicts
- GET /api/storage/overview -> per-node state, key count, and stats across storage nodes
- GET /api/storage/keys -> list distinct keys stored across healthy storage nodes (viewer)
- GET /api/storage/key/{key} -> value and version for a key on each storage node side by side
- POST /api/storage/test-write -> execute a test write (key, value) through an active API node
- GET /api/storage/test-read?key= -> execute a test read (key) through an active API node showing quorum acks and stale flag (viewer)
- GET /api/fs/cluster -> proxy FS Master cluster status (servers, under_replicated_count, under_replicated_chunks)
- GET /api/fs/files -> proxy FS Master file list
- GET /api/fs/files/{name} -> proxy FS Master file metadata including chunks and replica locations (viewer)
- DELETE /api/fs/files/{name} -> delete file from FS Master (operator)
- POST /api/fs/upload -> multipart file upload proxied to FS Master and chunk servers
- GET /api/fs/download/{name} -> stream verified file bytes from Sentinel FS with X-Sha256 header
- POST /api/fs/restart-servers -> restart stopped chunk server containers immediately (operator)
- GET /api/cache/stats -> aggregate cache stats and hit ratio across API nodes and Redis counters
- GET /api/config/cache -> read cache configuration (enabled, ttl_s)
- POST /api/config/cache -> update cache configuration (enabled, ttl_s) at runtime
- GET /api/sla -> rolling-window SLO status (availability, p95, p99 with current, target, budget_remaining_pct, burn_rate, status), violation_minutes, and penalty
- GET /api/sla/report -> JSON SLA report with uptime, incidents (from events), avg_mttd_s, avg_mttr_s, budget_used, and penalty
- GET /api/sla/report.md -> Markdown-formatted SLA report
- POST /api/auth/login body: {username, password} -> JWT access token with username and role (public; 5 failed logins per user+IP lock for 60s with HTTP 429)
- GET /api/security/summary -> blocked counts by type (flood, bruteforce, oversize, injection, cross_tenant), last 20 blocked events, and active lockouts (viewer)
- GET /api/audit?limit=100 -> recent non-GET controller audit log entries from /data/audit.log (admin only)
- POST /api/apps -> deploy a hosted app (name regex ^[a-z][a-z0-9-]{2,20}$, replicas 1..6 default 3) from multipart static zip (<=10 MB, builds sentinel-app-<name> from nginx:alpine), auto-detect project zip (type="auto_detect": Python requirements.txt on port 8000, Node package.json on port 3000 with 1 replica / 512m / 0.5 CPU, or static Nginx fallback), or allowlisted image (hosting.allowed_images); starts spread replicas on edge network (64m static / 512m full-stack), writes Gateway Nginx routing & reloads, returns public links (admin or operator)
- GET /api/apps -> list deployed hosted apps with replica health and public links (viewer)
- GET /api/apps/{name} -> inspect one hosted app, containers, and public links (viewer)
- DELETE /api/apps/{name} -> remove Gateway Nginx configs, app containers, node state, and built zip image (admin or operator)
- POST /api/apps/{name}/kill-replica -> stop one app replica container to trigger failure detection and self-healing (admin or operator)
- POST /api/apps/{name}/scale body: {replicas} -> scale hosted app replicas (1..6) and reload Gateway Nginx (admin or operator)
- POST /api/vote/intent body: {poll, vote_id, retry_window_s?} -> record intended vote before /vote submission (public)
- POST /api/vote/duplicate body: {poll, vote_id} -> record duplicate vote rejection (operator)
- POST /api/vote/finished body: {poll, vote_id?} -> mark vote retry attempts finished (public)
- POST /api/vote/reset?poll= -> reset recorded vote intents and duplicate counters (operator)
- GET /api/vote/integrity?poll= -> intended, stored, lost, duplicates_rejected, pending, and storage_nodes_answered (viewer)
- POST /api/arena/join body: {handle} -> register arena player in memory and return player_id (public)
- GET /api/arena/leaderboard?limit=10 -> top arena players ordered by score (1/blocked + 10/s p95 above target) (public)
- GET /api/arena/status -> blocked_pct, real_user_p95_ms (500ms background canary), availability_pct during attacks, and site_status (holding / under pressure) (public)
- POST /api/arena/reset -> reset in-memory arena players, stats, and canary history (operator)
- POST /internal/arena/attempt body: {player_id?, attack_type, blocked} -> internal attempt counter enforcing 50/s per-player fairness limit (operator)
- GET /api/overview -> managed nodes by role, availability, workloads (apps + batch jobs), open incidents, four health bars (compute CPU, storage use, network latency, gateway load), and zone status (viewer)
- GET /api/assistant/explain?topic=status|changes|next|recovery -> rule-based explanation with provenance (event ids and metric names) and recovery approval card targeting POST /api/chaos/recover_all (viewer)
- GET /api/jobs, POST /api/jobs, GET /api/jobs/{id}, GET /api/jobs/{id}/timeline, GET /api/jobs/{id}/result, POST /api/jobs/{id}/cancel, POST /api/jobs/{id}/retry, GET /api/workers -> proxy Batch Master jobs, timeline, result, cancel/retry, and workers (GET viewer; POST operator)
- GET /api/schedule/jobs, POST /api/schedule/jobs, DELETE /api/schedule/jobs/{id} -> recurring weekly scheduled jobs (GET viewer; POST/DELETE operator)
- GET /api/tenants -> configured tenant tiers with live rate limits, blocked request telemetry, and SLA status (viewer)
- GET /api/security/posture -> failed logins, lockouts, blocked requests by type, active admin sessions, defences on/off, and last 20 findings (viewer)
- GET /api/config/security, POST /api/config/security, POST /api/security/playbooks/{action}, POST /api/security/simulate-attack -> runtime security defence switches, admin response playbooks (lockdown_rate_limits, rotate_tokens, isolate_tenant), and controlled attack simulator (GET viewer; simulate operator; config/playbooks admin)
- GET /api/anomalies, POST /api/anomalies/{id}/ack, POST /api/anomalies/{id}/dismiss -> z-score anomaly detection and operator acknowledgement/dismissal (GET viewer; POST operator)
- GET /api/replay?from=&to= -> historical metrics persisted every 2s to /data/metrics.jsonl, events, and incident windows for replay (viewer)
- GET /api/experiments/results -> CSV experiment outputs from experiments/results/ (viewer)
- GET /api/public/status -> sanitized public cluster status, components, zones, active incidents, and sparkline (public, no login)
- GET /api/public/lan-address -> reachable LAN IP/URLs for mobile QR codes (public, no login)
- GET /api/apps/samples, GET /api/apps/releases, POST /api/apps/{name}/autoscale, POST /api/apps/{name}/rollback -> bundled sample sites, hosted app release history, per-app CPU autoscaling toggle, and release rollback (GET viewer; POST operator)
- GET /api/vote/results, POST /api/vote/cast-batch, POST /api/vote/bots, POST /api/vote/break-storage, POST /api/vote/restore -> Live Vote consensus chamber replica responses, batch vote runner, continuous bot toggle, and storage partition/restore controls (GET viewer; POST operator)
- POST /api/arena/simulate -> execute controlled Attack Arena probes against Gateway /arena/attack/{type} (operator)
- POST /api/autoscale/simulate, POST /api/autoscale/ramp -> Predictive Scaling what-if capacity simulator and live RPS ramp runner (operator; GET /api/autoscale/forecast extended with lower/upper confidence bounds)
- Control-plane roles (JWT via Authorization: Bearer or WebSocket /ws?token=):
  - public: GET /health, POST /api/auth/login, public status endpoint
  - viewer: every GET endpoint (except /api/audit) and WebSocket /ws
  - operator: viewer permissions + POST /api/chaos/*, POST /api/nodes/{name}/kill, scale actions, POST /api/apps, DELETE /api/apps/{name}, POST /api/apps/{name}/kill-replica, POST /api/apps/{name}/scale, POST /api/events*, POST /api/checker/*, POST /api/storage/test-write, POST /api/scheduler/simulate, POST /api/fs/upload
  - admin: operator permissions + POST /api/config/*, app management, GET /api/audit
Storage node (port 7000):
- GET /health -> status, node
- GET /store -> list keys with versions; supports ?prefix=, ?after_key=, ?limit=, and ?include_values=
- GET /store/{key} -> full record (key, value, version vector, ts, deleted) or 404
- PUT /store/{key} body: {value, version (vector), ts} -> {applied, record}; accepts if incoming version is after or concurrent-but-newer; ignores if older
- GET /admin/stats -> key_count, writes, ignored_writes, syncs, keys_pulled, keys_pushed, node
- POST /admin/partition -> configure blocked peer nodes during network partition
- GET /admin/partition -> retrieve current blocked peer node configuration
- WebSocket /ws message format:
  - On connect: {type: 'snapshot', payload: {nodes: [...], events: [...] (last 50)}}
  - Live stream: {type: 'event', payload: Event} on every event
  - Live stream: {type: 'node', payload: NodeInfo} on every node state change
  - Live stream: {type: 'arena_leaderboard', payload: {leaderboard: [...], total_players, site_status}} on arena leaderboard updates
  - Heartbeat: {type: 'ping'} every 15 seconds
FS Master (port 7100):
- GET /health -> status, service, files_count, alive_servers, dead_servers, replayed_ops
- POST /files body: {name, size_bytes} -> file metadata and planned chunks (chunk_id, index, size_bytes, sha256, locations across 3 zones least-used-first)
- POST /files/{name}/commit body: {checksums} -> marks file complete and stores chunk sha256 checksums
- GET /files -> {files, count}
- GET /files/{name} -> file metadata with chunks and locations
- DELETE /files/{name} -> {status, name}
- POST /heartbeat body: {server, zone, used_bytes, chunk_ids, corrupt_ids} -> updates chunk server last_seen/inventory (dead after 6s) and drops reported corrupt_ids
- GET /cluster -> servers (state, used_bytes, chunk_count, last_seen), alive_count, dead_count, chunk_replica_counts, chunks, under_replicated_count, under_replicated_chunks
FS Chunk Server (port 7200):
- GET /health -> status, service, node, zone, chunk_count, used_bytes
- PUT /chunk/{id} raw bytes (headers: X-Sha256, optional X-Forward-To) -> verifies SHA-256, stores under /data/chunks, and forwards down pipeline before acknowledging
- GET /chunk/{id} -> raw chunk bytes with headers X-Sha256 and X-Node
- DELETE /chunk/{id} -> {status, chunk_id, node}
- POST /chunk/{id}/replicate body: {to} -> pushes chunk and X-Sha256 to target chunk server
Batch Master (port 7300):
- GET /health -> status, service, jobs_count, alive_workers, dead_workers
- POST /jobs body: {type, input, reducers} -> creates wordcount job with one map task per FS chunk
- GET /jobs -> {jobs, count}
- GET /jobs/{id} -> job state, locality metrics, and tasks (state, worker, start, end, locality, outputs)
- GET /jobs/{id}/timeline -> job map, shuffle, and reduce phase Gantt timeline
- GET /jobs/{id}/result -> merged top 50 rows and total_keys across FS result parts
- POST /jobs/{id}/cancel, POST /jobs/{id}/retry -> cancel an active job or retry a job with the same parameters
- GET /tasks/next?worker=NAME -> assigns next pending map task preferring worker's zone (locality_hit)
- GET /tasks/{id}/status -> whether task attempt is currently active
- POST /tasks/{id}/done body: {outputs} -> marks task completed and stores partition output metadata
- POST /tasks/{id}/failed body: {error} -> marks task and job failed
- POST /heartbeat body: {worker, zone, running_tasks} -> updates worker liveness (dead after 6s)
- GET /workers -> {workers, alive_count, dead_count}
Batch Worker (port 7310):
- GET /health -> status, service, node, zone, running_tasks, completed_tasks
- GET /inter/{job}/{task}/{part} -> intermediate partitioned wordcount JSON from /data/inter

## 8. config.yaml (single source of settings) 
cluster (api_replicas 3, min 2, max 8), health (interval_s 1, suspect_after 2, fail_after 3, timeout_s 0.8), autoscale (scale_up_cpu 75, scale_down_cpu 35, up_window_s 5, down_window_s 30, cooldown_s 20, mode reactive), storage (n 3, w 2, r 2, mode strong), cache (enabled true, ttl_s 10), sla (availability 99.9, p95_ms 250, p99_ms 500, window_s 600, penalty_per_violation_minute 10), tenants (gold, silver, bronze). Services read it through sentinel_common.config. No settings hardcoded in code. 

## 9. Coding rules 
- Type hints, small files (under 300 lines), simple clear comments 
- Hostnames and ports come from environment variables or config, never hardcoded 
- Every service has GET /health, a Dockerfile, and at least one test 
- JSON logs, one line per event 
- Do not add libraries outside the stack in section 2 without asking 
- Do not edit files outside the task scope. Do not rename contracts. 
- If this brief conflicts with a task, STOP and ask. 

## 10. FINISH STEPS (after every task) 
1. Run the task's DONE WHEN test. If it fails, fix it and run again until it passes. 
2. Run all existing tests (pytest). Nothing from earlier tasks may break. 
3. Update PROGRESS.md: task id, what was built, files created or changed, how to test, known issues. 
4. If you added endpoints, append them to section 7 of this brief. 
5. Local git only: git add -A and git commit -m with the task id. Never push anywhere. 
6. Print a 5-line summary and STOP. Do not start the next task.

## 11. DESIGN SOURCE OF TRUTH (dashboard)
- design/reference/sentinel-prototype.html is the approved design (Sentinel Prototype 2.1). Open it in a browser and read its HTML, CSS and JS before any dashboard task. Match its colors, type, spacing, layout, components and motion. Do not invent another style.
- Dashboard stack: React 18 + TypeScript + Vite, plain CSS variables, no UI library, no chart library, no router library (hash routes).
- Dark tokens (default): bg #0b0a12, surface #11101a, surface2 #171522, surface3 #1e1b2c, line #292538, line2 #39334d, text #f3f0fb, muted #918ba5, subtle #6d667f, violet #9b70ff, violet2 #7546e8, lav #c4a9ff, cyan #66d7e8, green #55d6a1, amber #f1b75c, red #ff647e, radius 12px.
- Light tokens ([data-theme=light]): bg #f2f0f7, surface #ffffff, surface2 #f8f6fc, surface3 #eeeaf7, line #e3deed, line2 #d3cbe3, text #211a31, muted #6e657f, subtle #8b829b, violet #7144d8, violet2 #5c32bd, lav #6542b7, cyan #168da2, green #13885f, amber #a76b13, red #cf3653.
- Fonts: Manrope (400 to 800) for text, DM Mono (400, 500) for labels and numbers, with system fallbacks.
- Shell: fixed 244px sidebar with the hex S brand mark, groups COMMAND, INFRASTRUCTURE, INTELLIGENCE, SIMULATION LABS, module numbers 00 to 11, a glowing violet bar on the active item and a profile card at the bottom. Sticky 66px top bar with breadcrumb, status pill, search (Ctrl or Cmd K), alerts, theme toggle. Floating AI orb with the label SENTINEL AI · READY. Right drawer, centered modal, search overlay. Under 820px the sidebar slides in from a menu button.
- Module page pattern: a hero card (eyebrow SENTINEL / MODULE nn · GROUP / NAME, large title, one-line description, Refresh button, one primary button, faint watermark icon), then KPI cards, then the module's own layout. Every module keeps its own layout. Never reuse one template.
- Layout rules (already fixed in the 2.1 prototype, keep them): a module layout is a main column plus ONE side column, and the side column is a vertical stack of panels, never panels side by side; stack to one column under 1000px; no text is clipped or overflows at 1440, 1024 and 390 px; every page has 120px bottom padding so the AI orb never covers content; the Control Center map fills its panel and its canvas resizes with the panel.
- Honesty: data from the real backend carries no tag. Anything the backend does not provide is labelled SIMULATED on screen.
- Visual check after every dashboard task: with Playwright take screenshots at 1440x900, 1024x768 and 390x844 of each page you built, save them in design/screens/, compare with the same page of the prototype, and fix every difference. Assert that no panel has horizontal overflow.

## 12. RESOURCE RULES (Docker is capped at 3 GB)
- Every container, in compose or started by the controller, has a memory limit: api 128m, storage 128m, chunk server 64m, fs-master 96m, batch worker 128m, controller 192m, gateway 64m, redis 64m, hosted app 64m, dashboard 64m.
- Optional heavy parts (Prometheus, Spark, the Go benchmark, the Kubernetes comparison, extra storage nodes, extra controllers) live in compose profiles that are OFF by default.
- Before finishing any task that adds containers, run docker stats --no-stream and report the total memory used. If the default stack uses more than 2.5 GB, stop and tell me before continuing.
- Whatever a task adds (folders, ports, endpoints) is appended to sections 3, 4 and 7 of this brief by that task.
