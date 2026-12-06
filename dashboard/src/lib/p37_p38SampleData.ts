import type {
  AnomalyRecord,
  AuditLogEntry,
  BatchJobRecord,
  BatchJobTimelineResponse,
  BatchWorkerRecord,
  ExperimentResultFile,
  PlacementConfig,
  PublicStatusResponse,
  ReplayResponse,
  ScheduledJob,
  SchedulerSimulationResponse,
  SecurityPostureResponse,
  TenantsOverviewResponse,
} from '../types/p37_p38.js';

export const SAMPLE_BATCH_JOBS: BatchJobRecord[] = [
  {
    job_id: 'job-sim-001',
    type: 'wordcount',
    input: 'datasets/telemetry.bin',
    reducers: 2,
    state: 'running',
    map_total: 4,
    map_completed: 3,
    reduce_total: 2,
    reduce_completed: 0,
    locality_hit_pct: 91.2,
    started_at: Date.now() / 1000 - 18,
  },
  {
    job_id: 'job-sim-002',
    type: 'invertedindex',
    input: 'readme.txt',
    reducers: 2,
    state: 'queued',
    map_total: 2,
    map_completed: 0,
    reduce_total: 2,
    locality_hit_pct: 0,
  },
  {
    job_id: 'job-sim-003',
    type: 'loganalysis',
    input: 'logs/gateway.log',
    reducers: 1,
    state: 'failed',
    map_total: 2,
    map_completed: 1,
    reduce_total: 1,
    locality_hit_pct: 50,
    error: 'Simulated worker timeout on map-1',
  },
  {
    job_id: 'job-sim-004',
    type: 'wordcount',
    input: 'readme.txt',
    reducers: 2,
    state: 'completed',
    map_total: 2,
    map_completed: 2,
    reduce_total: 2,
    reduce_completed: 2,
    locality_hit_pct: 100,
    started_at: Date.now() / 1000 - 140,
    finished_at: Date.now() / 1000 - 118,
  },
];

export const SAMPLE_BATCH_WORKERS: BatchWorkerRecord[] = [
  { worker: 'worker-1', zone: 'zone-a', state: 'healthy', running_tasks: 1, tasks_completed: 12, tasks_failed: 0 },
  { worker: 'worker-2', zone: 'zone-b', state: 'healthy', running_tasks: 1, tasks_completed: 10, tasks_failed: 0 },
  { worker: 'worker-3', zone: 'zone-c', state: 'healthy', running_tasks: 1, tasks_completed: 9, tasks_failed: 1 },
  { worker: 'worker-4', zone: 'zone-a', state: 'healthy', running_tasks: 0, tasks_completed: 8, tasks_failed: 0 },
];

export const SAMPLE_BATCH_TIMELINE: BatchJobTimelineResponse = {
  job_id: 'job-sim-001',
  type: 'wordcount',
  state: 'running',
  count: 4,
  timeline: [
    { task_id: 'map-0', worker: 'worker-1', phase: 'map', state: 'completed', start: 0, end: 5.2, start_ts: 0, end_ts: 5.2, duration_s: 5.2, locality_hit: true, retries: 0 },
    { task_id: 'map-1', worker: 'worker-2', phase: 'map', state: 'completed', start: 0.4, end: 6.1, start_ts: 0.4, end_ts: 6.1, duration_s: 5.7, locality_hit: true, retries: 0 },
    { task_id: 'map-2', worker: 'worker-3', phase: 'map', state: 'running', start: 1.0, end: 8.5, start_ts: 1.0, end_ts: 8.5, duration_s: 7.5, locality_hit: false, retries: 1 },
    { task_id: 'reduce-0', worker: 'worker-4', phase: 'reduce', state: 'queued', start: 6.2, end: 9.0, start_ts: 6.2, end_ts: 9.0, duration_s: 2.8, locality_hit: true, retries: 0 },
  ],
};

export const SAMPLE_SCHEDULED_JOBS: ScheduledJob[] = [
  { id: 'sched-001', name: 'etl-customer-sync', cpu: 2.0, day: 'MON', slot: '04:00' },
  { id: 'sched-002', name: 'warehouse-rollup', cpu: 3.0, day: 'TUE', slot: '08:00' },
  { id: 'sched-003', name: 'sla-digest-export', cpu: 1.0, day: 'THU', slot: '12:00' },
  { id: 'sched-004', name: 'ml-feature-build', cpu: 4.0, day: 'SAT', slot: '16:00' },
];

export const SAMPLE_PLACEMENT_CONFIG: PlacementConfig = {
  placement: 'spread',
  strategy: 'spread',
  max_nodes_per_zone: 4,
};

export const SAMPLE_SCHEDULER_SIM: Record<'fifo' | 'fair_share' | 'bin_packing', SchedulerSimulationResponse> = {
  fifo: {
    algorithm: 'fifo',
    makespan: 34,
    average_wait: 11.4,
    utilisation_pct: 71.2,
    metrics: { makespan: 34, average_wait: 11.4, utilisation_pct: 71.2 },
    schedule: [
      { job: 'job-01', machine: 'api-1', start: 0, end: 8 },
      { job: 'job-02', machine: 'api-2', start: 0, end: 11 },
      { job: 'job-03', machine: 'api-3', start: 2, end: 14 },
    ],
  },
  fair_share: {
    algorithm: 'fair_share',
    makespan: 29,
    average_wait: 7.6,
    utilisation_pct: 82.5,
    metrics: { makespan: 29, average_wait: 7.6, utilisation_pct: 82.5 },
    schedule: [
      { job: 'job-01', machine: 'api-1', start: 0, end: 7 },
      { job: 'job-02', machine: 'api-2', start: 0, end: 9 },
      { job: 'job-03', machine: 'api-3', start: 0, end: 10 },
    ],
  },
  bin_packing: {
    algorithm: 'bin_packing',
    makespan: 26,
    average_wait: 6.2,
    utilisation_pct: 91.4,
    metrics: { makespan: 26, average_wait: 6.2, utilisation_pct: 91.4 },
    schedule: [
      { job: 'job-01', machine: 'api-1', start: 0, end: 8 },
      { job: 'job-02', machine: 'api-1', start: 8, end: 15 },
      { job: 'job-03', machine: 'api-2', start: 0, end: 11 },
    ],
  },
};

export const SAMPLE_TENANTS_OVERVIEW: TenantsOverviewResponse = {
  tenants: [
    { id: 'gold', tenant_code: 'SN-G001', name: 'Gold Tier', plan: 'ENTERPRISE', rate_limit_per_s: 50, isolated: false, blocked_events: 0, sla_pct: 99.98, status: 'healthy' },
    { id: 'silver', tenant_code: 'SN-S002', name: 'Silver Tier', plan: 'BUSINESS', rate_limit_per_s: 20, isolated: false, blocked_events: 1, sla_pct: 99.96, status: 'healthy' },
    { id: 'bronze', tenant_code: 'SN-B003', name: 'Bronze Tier', plan: 'STARTER', rate_limit_per_s: 5, isolated: false, blocked_events: 4, sla_pct: 99.91, status: 'at_risk' },
  ],
  load_shedding: {
    active: false,
    implemented: false,
    note: 'Per-tenant load shedding was skipped in P27; gateway & tenant rate limiting are active.',
  },
};

export const SAMPLE_SECURITY_POSTURE: SecurityPostureResponse = {
  score: 96,
  threat_level: 'NOMINAL',
  signals_per_hour: 4,
  failed_logins: 2,
  failed_logins_1h: 2,
  lockouts: [],
  active_lockouts_count: 0,
  blocked_requests_by_type: { flood: 3, injection: 1 },
  total_blocked: 4,
  active_admin_sessions: 1,
  total_active_sessions: 2,
  sessions: [{ username: 'admin', role: 'admin', exp: Math.floor(Date.now() / 1000) + 1800, iat: Math.floor(Date.now() / 1000), last_seen: Math.floor(Date.now() / 1000) }],
  token_generation: 1,
  defences: { jwt_auth: true, login_lockout: true, rate_limiting: true, input_validation: true },
  rate_limit_per_s: { gold: 50, silver: 20, bronze: 5 },
  isolated_tenants: [],
  lockdown_active: false,
  last_20_findings: [
    {
      id: 'sim-find-1',
      title: 'Attack Blocked · Flood',
      attack_type: 'flood',
      severity: 'warning',
      source: 'gateway',
      status: 'blocked',
      ts: new Date().toISOString(),
      message: 'Simulated burst rate limit enforced (HTTP 429) for bronze tenant.',
    },
  ],
};

export const SAMPLE_AUDIT_LOGS: AuditLogEntry[] = [
  { ts: new Date().toISOString(), username: 'admin', role: 'admin', method: 'POST', path: '/api/config/security', status_code: 200 },
  { ts: new Date(Date.now() - 60000).toISOString(), username: 'operator', role: 'operator', method: 'POST', path: '/api/jobs', status_code: 201 },
];

export const SAMPLE_ANOMALIES: AnomalyRecord[] = [
  {
    id: 'anom-sim-p95',
    metric: 'p95_ms',
    label: 'p95 Latency',
    unit: 'ms',
    value: 142.0,
    baseline_mean: 28.4,
    baseline_std: 4.1,
    z_score: 3.4,
    change_pct: 400.0,
    confidence: 95.8,
    severity: 'warning',
    source: 'metrics_collector',
    status: 'open',
    detected_at: new Date().toISOString(),
    timestamp: Date.now() / 1000,
    message: 'p95 Latency deviated +3.40σ (142.00ms vs baseline 28.40ms)',
  },
];

export const SAMPLE_REPLAY: ReplayResponse = {
  from_ts: Date.now() / 1000 - 300,
  to_ts: Date.now() / 1000,
  count: 8,
  samples: Array.from({ length: 8 }, (_, idx) => ({
    ts: new Date(Date.now() - (7 - idx) * 30000).toISOString(),
    timestamp: Date.now() / 1000 - (7 - idx) * 30,
    rps: 18 + idx * 3,
    error_rate: idx === 5 ? 0.04 : 0.002,
    p50_ms: 11 + idx,
    p95_ms: idx === 5 ? 168 : 26 + idx * 2,
    p99_ms: idx === 5 ? 290 : 48 + idx * 3,
    cpu_percent: 22 + idx * 4,
    healthy_nodes: idx === 5 ? 16 : 17,
    open_incidents_count: idx === 5 ? 1 : 0,
    nodes: {
      'api-1': 'healthy',
      'api-2': idx === 5 ? 'suspect' : 'healthy',
      'api-3': 'healthy',
      'storage-1': 'healthy',
      'storage-2': 'healthy',
      'worker-1': 'healthy',
    },
  })),
  events: [
    { id: 'sim-evt-replay', ts: new Date().toISOString(), type: 'latency_spike', severity: 'warning', node: 'api-2', message: 'Simulated p95 spike replayed during load burst' },
  ],
  incidents: [
    { id: 'inc-sim-window', title: 'Last 15 minutes window', type: 'window', severity: 'warning', message: 'Simulated spike window' },
  ],
};

export const SAMPLE_EXPERIMENTS: ExperimentResultFile[] = [
  {
    name: 'scaling_compare.csv',
    columns: ['mode', 'second', 'rps', 'replicas', 'p95_ms'],
    row_count: 10,
    rows: [
      { mode: 'reactive', second: '5', rps: '45', replicas: '2', p95_ms: '38' },
      { mode: 'reactive', second: '15', rps: '140', replicas: '3', p95_ms: '264' },
      { mode: 'reactive', second: '25', rps: '110', replicas: '4', p95_ms: '112' },
      { mode: 'predictive', second: '5', rps: '45', replicas: '3', p95_ms: '29' },
      { mode: 'predictive', second: '15', rps: '140', replicas: '4', p95_ms: '82' },
      { mode: 'predictive', second: '25', rps: '110', replicas: '4', p95_ms: '41' },
    ],
    summary: {
      reactive: { samples: 30, peak_p95_ms: 264, avg_p95_ms: 118.4 },
      predictive: { samples: 30, peak_p95_ms: 82, avg_p95_ms: 48.2 },
    },
  },
];

export const SAMPLE_PUBLIC_STATUS: PublicStatusResponse = {
  status: 'operational',
  updated_at: new Date().toISOString(),
  uptime_pct: 99.98,
  sla_status: 'ok',
  p95_ms: 24.5,
  p99_ms: 48.1,
  rps: 32.4,
  total_nodes: 17,
  healthy_nodes: 17,
  components: [
    { name: 'API Service Cluster', healthy: 3, total: 3, status: 'operational' },
    { name: 'Replicated KV Storage', healthy: 3, total: 3, status: 'operational' },
    { name: 'Sentinel File System', healthy: 6, total: 6, status: 'operational' },
    { name: 'Batch Compute Workers', healthy: 4, total: 4, status: 'operational' },
    { name: 'Redis Cache Tier', healthy: 1, total: 1, status: 'operational' },
  ],
  zones: [
    { zone: 'zone-a', status: 'operational', healthy: 6, total: 6, avg_latency_ms: 4.1 },
    { zone: 'zone-b', status: 'operational', healthy: 6, total: 6, avg_latency_ms: 5.2 },
    { zone: 'zone-c', status: 'operational', healthy: 5, total: 5, avg_latency_ms: 4.8 },
  ],
  active_incidents: [],
  sparkline: [
    { time: 'T-50s', rps: 26, p95_ms: 22 },
    { time: 'T-40s', rps: 29, p95_ms: 24 },
    { time: 'T-30s', rps: 31, p95_ms: 23 },
    { time: 'T-20s', rps: 34, p95_ms: 25 },
    { time: 'T-10s', rps: 32, p95_ms: 24 },
  ],
};
