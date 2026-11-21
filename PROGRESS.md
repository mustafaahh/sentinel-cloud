# PROGRESS LOG

Rule: the newest entry goes at the bottom. Keep each entry short.

## Status
- Last completed task: P10
- Next task: P11

## Entries
- P00 to P07: Done. Base 3 API nodes, dynamic Gateway, Controller, health monitoring, and self-healing recovery are operational.
- P08: Event bus and live WebSocket. Built EventBus pub/sub (asyncio queues), EventStore (ring buffer of 1000), append-only persistence to /data/events.log, and /ws endpoint (initial snapshot of nodes and last 50 events, live streaming for events and node states, 15s heartbeat ping). Created tools/ws_listen.py and unit tests in tests/unit/test_event_bus.py. Tested with pytest and live stop of api-2. No known issues.
- P09: Chaos engine (version 1). Implemented ChaosEngine with POST /api/chaos/{action} (kill_api, delay, drop, cpu_stress, recover_all, and 501 stubs), GET /api/chaos/active with remaining seconds, events chaos_started/chaos_ended, and GET/POST /chaos in API nodes. Created unit tests in tests/unit/test_chaos.py. Verified delay on one node via gateway /whoami, automatic expiry after 10s, and recover_all. No known issues.
- P10: Metrics collector, load generator and traffic spike chaos. Implemented MetricsCollector scraping /metrics of healthy API nodes every second with 10-minute ring buffer, computing rps, error_rate, p50/p95/p99, and cpu_percent. Added GET /api/metrics/summary and GET /api/metrics/history?seconds=120. Implemented async LoadGenerator CLI in tools/loadgen.py and ChaosEngine action spike (POST /api/chaos/spike) as background task against the gateway with chaos_started/chaos_ended events. Added math/rate unit tests in tests/unit/test_metrics_math.py. Tested with loadgen 100 RPS for 15s, verified live metrics summary under load, and verified pytest suite (34 passed). No known issues.
