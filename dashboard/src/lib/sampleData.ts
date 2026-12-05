import type {
  AssistantResponse,
  AssistantTopic,
  CheckerReport,
  FsClusterResponse,
  FsFileDetail,
  FsFileSummary,
  MetricsSummary,
  NodeInfo,
  OverviewData,
  PartitionState,
  SentinelEvent,
  SlaSnapshot,
  StorageConfig,
  StorageKeyDetailResponse,
  StorageKeysListResponse,
  StorageOverviewResponse,
} from '../types/sentinel.js';

export const SAMPLE_NODES: NodeInfo[] = [
  { name: 'api-1', role: 'api', zone: 'zone-a', state: 'healthy', last_latency_ms: 8.4, consecutive_failures: 0, cpu_percent: 32.1, memory_mb: 58.4, memory_limit_mb: 256, memory_pct: 22.8 },
  { name: 'api-2', role: 'api', zone: 'zone-b', state: 'healthy', last_latency_ms: 9.1, consecutive_failures: 0, cpu_percent: 36.8, memory_mb: 59.1, memory_limit_mb: 256, memory_pct: 23.1 },
  { name: 'api-3', role: 'api', zone: 'zone-c', state: 'healthy', last_latency_ms: 10.2, consecutive_failures: 0, cpu_percent: 29.4, memory_mb: 56.2, memory_limit_mb: 256, memory_pct: 22.0 },
  { name: 'storage-1', role: 'storage', zone: 'zone-a', state: 'healthy', last_latency_ms: 4.1, consecutive_failures: 0, cpu_percent: 8.2, memory_mb: 44.9, memory_limit_mb: 128, memory_pct: 35.1 },
  { name: 'storage-2', role: 'storage', zone: 'zone-b', state: 'healthy', last_latency_ms: 4.8, consecutive_failures: 0, cpu_percent: 7.4, memory_mb: 46.1, memory_limit_mb: 128, memory_pct: 36.0 },
  { name: 'storage-3', role: 'storage', zone: 'zone-c', state: 'healthy', last_latency_ms: 5.2, consecutive_failures: 0, cpu_percent: 7.9, memory_mb: 41.2, memory_limit_mb: 128, memory_pct: 32.2 },
  { name: 'chunk-1', role: 'chunk', zone: 'zone-a', state: 'healthy', last_latency_ms: 3.1, consecutive_failures: 0, cpu_percent: 4.3, memory_mb: 43.3, memory_limit_mb: 128, memory_pct: 33.8 },
  { name: 'chunk-2', role: 'chunk', zone: 'zone-b', state: 'healthy', last_latency_ms: 3.5, consecutive_failures: 0, cpu_percent: 4.1, memory_mb: 42.8, memory_limit_mb: 128, memory_pct: 33.4 },
  { name: 'worker-1', role: 'worker', zone: 'zone-a', state: 'healthy', last_latency_ms: 5.9, consecutive_failures: 0, cpu_percent: 11.5, memory_mb: 47.7, memory_limit_mb: 128, memory_pct: 37.3 },
];

export const SAMPLE_CACHE_NODE: NodeInfo = {
  name: 'redis',
  role: 'cache',
  zone: 'zone-a',
  state: 'healthy',
  last_latency_ms: 1.2,
  consecutive_failures: 0,
  cpu_percent: 2.4,
  memory_mb: 6.4,
  memory_limit_mb: 64,
  memory_pct: 10.0,
};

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
  cache_node: SAMPLE_CACHE_NODE,
  active_faults: [],
  active_faults_count: 0,
};

export const SAMPLE_PARTITION: PartitionState = {
  active: false,
  groups: [],
  seconds_remaining: 0,
};

export const SAMPLE_STORAGE_OVERVIEW: StorageOverviewResponse = {
  nodes: {
    'storage-1': { node: 'storage-1', state: 'healthy', key_count: 24, stats: { key_count: 24, writes: 48, ignored_writes: 0, syncs: 12, keys_pulled: 4, keys_pushed: 3 } },
    'storage-2': { node: 'storage-2', state: 'healthy', key_count: 24, stats: { key_count: 24, writes: 48, ignored_writes: 0, syncs: 12, keys_pulled: 3, keys_pushed: 4 } },
    'storage-3': { node: 'storage-3', state: 'healthy', key_count: 24, stats: { key_count: 24, writes: 48, ignored_writes: 0, syncs: 11, keys_pulled: 2, keys_pushed: 2 } },
  },
  healthy_nodes: 3,
  total_nodes: 3,
  total_keys: 24,
  total_writes: 144,
  total_syncs: 35,
  replication_health_pct: 100.0,
};

export const SAMPLE_STORAGE_CONFIG: StorageConfig = {
  n: 3,
  w: 2,
  r: 2,
  mode: 'strong',
};

export const SAMPLE_STORAGE_KEYS: StorageKeysListResponse = {
  keys: [
    { key: 'gold:demo', nodes: ['storage-1', 'storage-2', 'storage-3'], version: { 'api-1': 2 }, ts: Date.now() / 1000 - 40 },
    { key: 'gold:session-alpha', nodes: ['storage-1', 'storage-2', 'storage-3'], version: { 'api-2': 1 }, ts: Date.now() / 1000 - 120 },
  ],
  count: 2,
};

export const SAMPLE_STORAGE_KEY_DETAIL: StorageKeyDetailResponse = {
  key: 'gold:demo',
  in_sync: true,
  nodes: {
    'storage-1': { exists: true, value: 'sentinel-ok', version: { 'api-1': 2 }, ts: Date.now() / 1000 - 40 },
    'storage-2': { exists: true, value: 'sentinel-ok', version: { 'api-1': 2 }, ts: Date.now() / 1000 - 40 },
    'storage-3': { exists: true, value: 'sentinel-ok', version: { 'api-1': 2 }, ts: Date.now() / 1000 - 40 },
  },
};

export const SAMPLE_CHECKER_REPORT: CheckerReport = {
  total_ops: 12,
  puts: 6,
  gets: 6,
  failed_ops: 0,
  stale_reads: 0,
  lost_writes: 0,
  conflicts: 0,
  problems: [],
};

export const SAMPLE_FS_CLUSTER: FsClusterResponse = {
  servers: [
    { server: 'chunk-1', zone: 'zone-a', state: 'alive', used_bytes: 524288, chunk_count: 2, last_seen: Date.now() / 1000 },
    { server: 'chunk-2', zone: 'zone-b', state: 'alive', used_bytes: 524288, chunk_count: 2, last_seen: Date.now() / 1000 },
    { server: 'chunk-3', zone: 'zone-c', state: 'alive', used_bytes: 524288, chunk_count: 2, last_seen: Date.now() / 1000 },
    { server: 'chunk-4', zone: 'zone-a', state: 'alive', used_bytes: 262144, chunk_count: 1, last_seen: Date.now() / 1000 },
    { server: 'chunk-5', zone: 'zone-b', state: 'alive', used_bytes: 262144, chunk_count: 1, last_seen: Date.now() / 1000 },
    { server: 'chunk-6', zone: 'zone-c', state: 'alive', used_bytes: 262144, chunk_count: 1, last_seen: Date.now() / 1000 },
  ],
  alive_count: 6,
  dead_count: 0,
  replication: 3,
  chunk_size_kb: 256,
  chunks: {
    'datasets/telemetry.bin_chunk_0': {
      file_name: 'datasets/telemetry.bin',
      planned_replicas: 3,
      alive_planned_replicas: 3,
      actual_replicas: 3,
      locations: ['chunk-1', 'chunk-2', 'chunk-3'],
      actual_servers: ['chunk-1', 'chunk-2', 'chunk-3'],
    },
    'datasets/telemetry.bin_chunk_1': {
      file_name: 'datasets/telemetry.bin',
      planned_replicas: 3,
      alive_planned_replicas: 3,
      actual_replicas: 3,
      locations: ['chunk-4', 'chunk-5', 'chunk-6'],
      actual_servers: ['chunk-4', 'chunk-5', 'chunk-6'],
    },
  },
  chunk_replica_counts: {
    'datasets/telemetry.bin_chunk_0': 3,
    'datasets/telemetry.bin_chunk_1': 3,
  },
  under_replicated_count: 0,
  under_replicated_chunks: [],
};

export const SAMPLE_FS_FILES: FsFileSummary[] = [
  {
    name: 'datasets/telemetry.bin',
    size_bytes: 524288,
    chunk_size_bytes: 262144,
    chunk_count: 2,
    status: 'complete',
    created_at: Date.now() / 1000 - 300,
    committed_at: Date.now() / 1000 - 299,
  },
  {
    name: 'readme.txt',
    size_bytes: 4096,
    chunk_size_bytes: 262144,
    chunk_count: 1,
    status: 'complete',
    created_at: Date.now() / 1000 - 600,
    committed_at: Date.now() / 1000 - 599,
  },
];

export const SAMPLE_FS_FILE_DETAIL: FsFileDetail = {
  ...SAMPLE_FS_FILES[0],
  chunks: [
    { chunk_id: 'datasets/telemetry.bin_chunk_0', index: 0, size_bytes: 262144, sha256: 'e3b0c44298fc1c149afbf4c8996fb924', locations: ['chunk-1', 'chunk-2', 'chunk-3'] },
    { chunk_id: 'datasets/telemetry.bin_chunk_1', index: 1, size_bytes: 262144, sha256: '8f434346648f6b96df89dda901c5176b', locations: ['chunk-4', 'chunk-5', 'chunk-6'] },
  ],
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
