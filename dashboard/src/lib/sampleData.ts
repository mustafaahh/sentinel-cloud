import type {
  AssistantResponse,
  AssistantTopic,
  MetricsSummary,
  NodeInfo,
  OverviewData,
  SentinelEvent,
  SlaSnapshot,
} from '../types/sentinel.js';

export const SAMPLE_NODES: NodeInfo[] = [
  { name: 'api-1', role: 'api', zone: 'zone-a', state: 'healthy', last_latency_ms: 8.4, consecutive_failures: 0 },
  { name: 'api-2', role: 'api', zone: 'zone-b', state: 'healthy', last_latency_ms: 9.1, consecutive_failures: 0 },
  { name: 'api-3', role: 'api', zone: 'zone-c', state: 'healthy', last_latency_ms: 10.2, consecutive_failures: 0 },
  { name: 'storage-1', role: 'storage', zone: 'zone-a', state: 'healthy', last_latency_ms: 4.1, consecutive_failures: 0 },
  { name: 'storage-2', role: 'storage', zone: 'zone-b', state: 'healthy', last_latency_ms: 4.8, consecutive_failures: 0 },
  { name: 'storage-3', role: 'storage', zone: 'zone-c', state: 'healthy', last_latency_ms: 5.2, consecutive_failures: 0 },
  { name: 'chunk-1', role: 'chunk', zone: 'zone-a', state: 'healthy', last_latency_ms: 3.1, consecutive_failures: 0 },
  { name: 'chunk-2', role: 'chunk', zone: 'zone-b', state: 'healthy', last_latency_ms: 3.5, consecutive_failures: 0 },
  { name: 'worker-1', role: 'worker', zone: 'zone-a', state: 'healthy', last_latency_ms: 5.9, consecutive_failures: 0 },
];

export const SAMPLE_EVENTS: SentinelEvent[] = [
  {
    id: 'sim_evt_001',
    ts: new Date(Date.now() - 45_000).toISOString(),
    type: 'app_deployed',
    severity: 'info',
    node: 'controller',
    message: 'Simulated deployment completed (controller unreachable)',
  },
  {
    id: 'sim_evt_002',
    ts: new Date(Date.now() - 120_000).toISOString(),
    type: 'node_suspect',
    severity: 'warning',
    node: 'api-2',
    message: 'Simulated latency warning on api-2 while offline',
  },
];

export const SAMPLE_METRICS: MetricsSummary = {
  timestamp: Math.floor(Date.now() / 1000),
  rps: 38.4,
  error_rate: 0.002,
  p50_ms: 14.0,
  p95_ms: 46.0,
  p99_ms: 92.0,
  cpu_percent: 34.2,
  healthy_nodes: 9,
};

export const SAMPLE_METRICS_HISTORY: MetricsSummary[] = Array.from({ length: 16 }, (_, i) => ({
  timestamp: Math.floor(Date.now() / 1000) - (15 - i) * 5,
  rps: Number((28 + Math.sin(i * 0.6) * 8 + i * 0.5).toFixed(1)),
  error_rate: 0.002,
  p50_ms: 14,
  p95_ms: Number((38 + Math.cos(i * 0.5) * 9).toFixed(1)),
  p99_ms: 88,
  cpu_percent: Number((30 + Math.sin(i * 0.4) * 6).toFixed(1)),
  healthy_nodes: 9,
}));

export const SAMPLE_SLA: SlaSnapshot = {
  status: 'ok',
  window_s: 600,
  total_requests: 1240,
  total_failures: 2,
  violation_minutes: 0,
  penalty: 0,
  slos: {
    availability: { current: 99.84, target: 99.9, unit: '%', budget_remaining_pct: 84, burn_rate: 0.4, status: 'ok' },
    p95: { current: 46, target: 250, unit: 'ms', budget_remaining_pct: 100, burn_rate: 0, status: 'ok' },
    p99: { current: 92, target: 500, unit: 'ms', budget_remaining_pct: 100, burn_rate: 0, status: 'ok' },
  },
};

export const SAMPLE_OVERVIEW: OverviewData = {
  ts: new Date().toISOString(),
  total_nodes: SAMPLE_NODES.length,
  healthy_nodes: SAMPLE_NODES.length,
  nodes_by_role: {
    api: { total: 3, healthy: 3, suspect: 0, failed: 0, starting: 0, other: 0 },
    storage: { total: 3, healthy: 3, suspect: 0, failed: 0, starting: 0, other: 0 },
    chunk: { total: 2, healthy: 2, suspect: 0, failed: 0, starting: 0, other: 0 },
    worker: { total: 1, healthy: 1, suspect: 0, failed: 0, starting: 0, other: 0 },
    app: { total: 0, healthy: 0, suspect: 0, failed: 0, starting: 0, other: 0 },
  },
  availability_pct: 99.92,
  sla_status: 'ok',
  p50_ms: 14,
  p95_ms: 46,
  p99_ms: 92,
  rps: 38.4,
  error_rate: 0.002,
  cpu_percent: 34.2,
  workloads: {
    active: 2,
    apps_count: 1,
    apps_healthy: 1,
    batch_running: 1,
    batch_queued: 0,
    batch_total: 4,
    batch_reachable: false,
  },
  open_incidents: [SAMPLE_EVENTS[1]],
  open_incidents_count: 1,
  critical_incidents_count: 0,
  warning_incidents_count: 1,
  health_bars: [
    { id: 'compute_cpu', label: 'Compute CPU', percent: 34.2, value_label: '34%', meta: '3/3 API nodes (SIMULATED)', status: 'ok' },
    { id: 'storage_use', label: 'Storage use', percent: 18.0, value_label: '18%', meta: 'Simulated storage tier', status: 'ok' },
    { id: 'network_latency', label: 'Network latency', percent: 18.4, value_label: '46 ms', meta: 'p95 vs 250 ms SLA (SIMULATED)', status: 'ok' },
    { id: 'gateway_load', label: 'Gateway load', percent: 12.8, value_label: '38 rps', meta: '0.20% err (SIMULATED)', status: 'ok' },
  ],
  zones: [
    { zone: 'zone-a', total: 4, healthy: 4, suspect: 0, failed: 0, avg_latency_ms: 5.4, status: 'operational' },
    { zone: 'zone-b', total: 3, healthy: 3, suspect: 0, failed: 0, avg_latency_ms: 5.8, status: 'operational' },
    { zone: 'zone-c', total: 2, healthy: 2, suspect: 0, failed: 0, avg_latency_ms: 7.7, status: 'operational' },
  ],
  active_faults: [],
  active_faults_count: 0,
};

export function sampleAssistantExplain(topic: AssistantTopic): AssistantResponse {
  const approval =
    topic === 'recovery'
      ? {
          action: 'recover_all',
          method: 'POST',
          endpoint: '/api/chaos/recover_all',
          target: 'Simulated chaos faults & degraded nodes',
          scope: 'Controller is unreachable; live recovery requires reconnecting to http://localhost:9000.',
          rollback_note: 'Non-destructive recovery clears injected faults without restarting healthy containers.',
          active_faults_count: 0,
          requires_role: ['operator' as const, 'admin' as const],
        }
      : null;

  return {
    topic,
    title: `Simulation Mode · ${topic.toUpperCase()}`,
    text: 'Controller is unreachable, so Sentinel is operating in SIMULATION mode with sample telemetry. Reconnect to the controller for live provenance and real recovery actions.',
    event_ids: ['sim_evt_001', 'sim_evt_002'],
    metric_names: ['cpu_percent', 'p95_ms', 'availability_pct'],
    provenance: [
      { kind: 'metric', name: 'cpu_percent', value: SAMPLE_METRICS.cpu_percent },
      { kind: 'metric', name: 'p95_ms', value: SAMPLE_METRICS.p95_ms },
      { kind: 'event', id: 'sim_evt_002', type: 'node_suspect', severity: 'warning', node: 'api-2' },
    ],
    approval,
  };
}
