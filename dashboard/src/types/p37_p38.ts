// P37 & P38 TypeScript interfaces (Batch Jobs, Scheduler Lab, SLA & Tenants, Security, Insights, Public Status)

export interface BatchTaskRecord {
  task_id: string;
  job_id?: string;
  phase?: 'map' | 'reduce' | string;
  state: string;
  worker?: string | null;
  preferred_worker?: string | null;
  locality_hit?: boolean;
  attempts?: number;
  retries?: number;
  start_ts?: number;
  end_ts?: number;
  duration_s?: number;
  partition?: number;
  chunk_id?: string;
  error?: string;
}

export interface BatchJobRecord {
  job_id: string;
  type: 'wordcount' | 'invertedindex' | 'loganalysis' | string;
  input: string;
  reducers: number;
  state: 'queued' | 'running' | 'completed' | 'failed' | 'cancelled' | string;
  map_total?: number;
  map_completed?: number;
  reduce_total?: number;
  reduce_completed?: number;
  locality_hit_pct?: number;
  created_at?: string | number;
  started_at?: string | number | null;
  finished_at?: string | number | null;
  error?: string | null;
  tasks?: BatchTaskRecord[];
  reduce_tasks?: BatchTaskRecord[];
}

export interface BatchWorkerRecord {
  worker: string;
  zone?: string;
  state: string;
  last_seen?: number | string;
  running_tasks?: number;
  tasks_completed?: number;
  tasks_failed?: number;
}

export interface BatchTimelineItem {
  task_id: string;
  worker: string | null;
  phase: 'map' | 'shuffle' | 'reduce' | string;
  state: string;
  start: string | number | null;
  end: string | number | null;
  start_ts?: number | null;
  end_ts?: number | null;
  duration_s?: number | null;
  locality_hit?: boolean | null;
  retries: number;
}

export interface BatchJobTimelineResponse {
  job_id: string;
  type: string;
  state: string;
  started_at?: string | number | null;
  finished_at?: string | number | null;
  timeline: BatchTimelineItem[];
  count: number;
}

export interface BatchJobResultResponse {
  job_id: string;
  type: string;
  state: string;
  parts?: string[];
  total_keys?: number;
  rows?: number | Array<{ key: string; value: number | string }>;
  top_50?: Record<string, number | string> | Array<[string, number] | Record<string, unknown>>;
}

export interface ScheduledJob {
  id: string;
  name: string;
  cpu: number;
  day: 'MON' | 'TUE' | 'WED' | 'THU' | 'FRI' | 'SAT' | 'SUN' | string;
  slot: '00:00' | '04:00' | '08:00' | '12:00' | '16:00' | '20:00' | string;
  created_at?: string;
}

export interface SchedulerSimulationItem {
  job: string;
  tenant?: string;
  machine: string;
  cpu?: number;
  start: number;
  end: number;
}

export interface SchedulerSimulationResponse {
  algorithm: 'fifo' | 'fair_share' | 'bin_packing' | string;
  schedule: SchedulerSimulationItem[];
  metrics: {
    makespan: number;
    average_wait: number;
    utilisation_pct: number;
  };
  makespan: number;
  average_wait: number;
  utilisation_pct: number;
}

export interface PlacementConfig {
  placement: string;
  strategy: string;
  max_nodes_per_zone: number;
}

export interface TenantOverviewItem {
  id: string;
  tenant_code: string;
  name: string;
  plan: string;
  rate_limit_per_s: number;
  isolated: boolean;
  blocked_events: number;
  sla_pct: number;
  status: 'healthy' | 'at_risk' | 'isolated' | string;
}

export interface TenantsOverviewResponse {
  tenants: TenantOverviewItem[];
  load_shedding: {
    active: boolean;
    implemented: boolean;
    note: string;
  };
}

export interface SecurityFinding {
  id: string;
  title: string;
  attack_type: string;
  severity: 'critical' | 'warning' | 'info' | 'high' | 'medium' | 'low' | string;
  source: string;
  status: string;
  ts: string;
  message: string;
  data?: Record<string, unknown>;
}

export interface SecurityLockout {
  ip: string;
  username?: string;
  locked_until?: string | number;
  seconds_remaining?: number;
  attempts?: number;
}

export interface ActiveSessionRecord {
  username: string;
  role: string;
  exp: number;
  iat: number;
  last_seen: number;
}

export interface SecurityDefences {
  jwt_auth: boolean;
  login_lockout: boolean;
  rate_limiting: boolean;
  input_validation: boolean;
}

export interface SecurityPostureResponse {
  score: number;
  threat_level: 'NOMINAL' | 'GUARDED' | 'ELEVATED' | string;
  signals_per_hour: number;
  failed_logins: number;
  failed_logins_1h: number;
  lockouts: SecurityLockout[];
  active_lockouts_count: number;
  blocked_requests_by_type: Record<string, number>;
  total_blocked: number;
  active_admin_sessions: number;
  total_active_sessions: number;
  sessions: ActiveSessionRecord[];
  token_generation: number;
  defences: SecurityDefences;
  rate_limit_per_s: Record<string, number>;
  isolated_tenants: string[];
  lockdown_active: boolean;
  last_20_findings: SecurityFinding[];
}

export interface SimulateAttackResponse {
  attack_type: string;
  requests_sent: number;
  blocked: number;
  rate_limited: number;
  status_codes: Record<string, number>;
  gateway_reachable: boolean;
  note?: string;
}

export interface AuditLogEntry {
  ts?: string;
  time?: string;
  user?: string;
  username?: string;
  role?: string;
  action?: string;
  method?: string;
  path?: string;
  status_code?: number;
  status?: number;
  detail?: string;
}

export interface AnomalyRecord {
  id: string;
  metric: string;
  label: string;
  unit: string;
  value: number;
  baseline_mean: number;
  baseline_std: number;
  z_score: number;
  change_pct: number;
  confidence: number;
  severity: 'critical' | 'warning' | string;
  source: string;
  status: 'open' | 'acknowledged' | 'dismissed' | string;
  detected_at: string;
  timestamp: number;
  message: string;
}

export interface ReplaySample {
  ts?: string;
  timestamp: number;
  rps: number;
  error_rate: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
  cpu_percent: number;
  healthy_nodes: number;
  open_incidents_count?: number;
  nodes?: Record<string, string>;
}

export interface ReplayIncident {
  id: string;
  title?: string;
  type?: string;
  severity: string;
  status?: string;
  start_ts?: number;
  end_ts?: number;
  ts?: string;
  message?: string;
}

export interface ReplayResponse {
  from_ts: number;
  to_ts: number;
  count: number;
  samples: ReplaySample[];
  events: Array<{
    id: string;
    ts?: string;
    type: string;
    severity: string;
    node?: string;
    message: string;
  }>;
  incidents: ReplayIncident[];
}

export interface ExperimentResultFile {
  name: string;
  columns: string[];
  row_count: number;
  rows: Array<Record<string, string>>;
  summary: Record<
    string,
    {
      samples: number;
      peak_p95_ms: number;
      avg_p95_ms: number;
    }
  >;
}

export interface PublicStatusResponse {
  status: 'operational' | 'degraded' | 'major_outage' | string;
  updated_at: string;
  uptime_pct: number;
  sla_status: string;
  p95_ms: number;
  p99_ms: number;
  rps: number;
  total_nodes: number;
  healthy_nodes: number;
  components: Array<{
    name: string;
    healthy: number;
    total: number;
    status: string;
  }>;
  zones: Array<{
    zone: string;
    status: string;
    healthy: number;
    total: number;
    avg_latency_ms: number;
  }>;
  active_incidents: Array<{
    id?: string;
    type?: string;
    severity?: string;
    message?: string;
    ts?: string;
  }>;
  sparkline: Array<{
    time?: string;
    rps: number;
    p95_ms: number;
  }>;
}
