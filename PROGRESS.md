# PROGRESS LOG

Rule: the newest entry goes at the bottom. Keep each entry short.

## Status
- Last completed task: P11
- Next task: P12

## Entries
- P00 to P07: Done. Base 3 API nodes, dynamic Gateway, Controller, health monitoring, and self-healing recovery are operational.
- P08: Event bus and live WebSocket. Built EventBus pub/sub (asyncio queues), EventStore (ring buffer of 1000), append-only persistence to /data/events.log, and /ws endpoint (initial snapshot of nodes and last 50 events, live streaming for events and node states, 15s heartbeat ping). Created tools/ws_listen.py and unit tests in tests/unit/test_event_bus.py. Tested with pytest and live stop of api-2. No known issues.
- P09: Chaos engine (version 1). Implemented ChaosEngine with POST /api/chaos/{action} (kill_api, delay, drop, cpu_stress, recover_all, and 501 stubs), GET /api/chaos/active with remaining seconds, events chaos_started/chaos_ended, and GET/POST /chaos in API nodes. Created unit tests in tests/unit/test_chaos.py. Verified delay on one node via gateway /whoami, automatic expiry after 10s, and recover_all. No known issues.
- P10: Metrics collector, load generator and traffic spike chaos. Implemented MetricsCollector scraping /metrics of healthy API nodes every second with 10-minute ring buffer, computing rps, error_rate, p50/p95/p99, and cpu_percent. Added GET /api/metrics/summary and GET /api/metrics/history?seconds=120. Implemented async LoadGenerator CLI in tools/loadgen.py and ChaosEngine action spike (POST /api/chaos/spike) as background task against the gateway with chaos_started/chaos_ended events. Added math/rate unit tests in tests/unit/test_metrics_math.py. Tested with loadgen 100 RPS for 15s, verified live metrics summary under load, and verified pytest suite (34 passed). No known issues.
- P11: Autoscaling (reactive). Implemented Autoscaler in services/controller/app/autoscaler.py evaluating average CPU of healthy API nodes every second (+1 node if > scale_up_cpu for up_window_s, +2 if above 90; -1 node if < scale_down_cpu for down_window_s; respecting cluster min/max and cooldown). Gentle scale-down: marks draining, updates gateway upstreams, waits 3s, then stops and removes container. Shares desired_replicas runtime state with reconciliation loop to prevent fighting, blocks during recovery, and publishes scale_up/scale_down events. Added GET and POST /api/config/autoscale. Added unit tests in tests/unit/test_autoscaler.py (10/10 passing). Verified DONE WHEN: chaos spike at 300 rps for 40s scaled replicas from 3 to 5, and returned to 3 after spike ended with scale events recorded. Full test suite passing (44/44). No known issues.
