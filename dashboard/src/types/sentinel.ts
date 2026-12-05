export type Role = 'viewer' | 'operator' | 'admin';

export type ThemeMode = 'dark' | 'light';

export type ModuleGroup =
  | 'COMMAND'
  | 'INFRASTRUCTURE'
  | 'INTELLIGENCE'
  | 'SIMULATION LABS';

export type ModuleId =
  | 'control'
  | 'storage'
  | 'filesystem'
  | 'jobs'
  | 'scheduler'
  | 'tenants'
  | 'security'
  | 'insights'
  | 'deploy'
  | 'vote'
  | 'arena'
  | 'scaling';

export interface ModuleDef {
  id: ModuleId;
  num: string;
  name: string;
  group: ModuleGroup;
  kicker: string;
  desc: string;
  icon: string;
  primaryActionLabel: string;
}

export interface AuthSession {
  token: string;
  username: string;
  role: Role;
  expiresAt?: number;
  simulationDemo?: boolean;
}

export type NodeHealthState =
  | 'starting'
  | 'healthy'
  | 'suspect'
  | 'failed'
  | 'replacing'
  | 'draining'
  | 'removed';

export interface NodeInfo {
  name: string;
  role: string;
  zone: string;
  state: NodeHealthState | string;
  last_latency_ms: number;
  consecutive_failures: number;
  app?: string;
}

export interface SentinelEvent {
  id: string;
  ts: string;
  time?: string;
  type: string;
  severity: 'info' | 'warning' | 'critical' | string;
  node: string | null;
  message: string;
  data?: Record<string, unknown>;
  count?: number;
}

export interface MetricsSummary {
  timestamp: number;
  time?: string;
  rps: number;
  error_rate: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
  cpu_percent: number;
  healthy_nodes: number;
}

export interface SloMetricEntry {
  current: number;
  target: number;
  unit: string;
  budget_remaining_pct: number;
  burn_rate: number;
  status: 'ok' | 'warning' | 'violated' | string;
}

export interface SlaSnapshot {
  status: 'ok' | 'warning' | 'violated' | string;
  window_s: number;
  total_requests: number;
  total_failures: number;
  violation_minutes: number;
  penalty: number;
  slos: {
    availability: SloMetricEntry;
    p95: SloMetricEntry;
    p99: SloMetricEntry;
  };
  updated_at?: string;
}

export interface RoleNodeCounts {
  total: number;
  healthy: number;
  suspect: number;
  failed: number;
  starting: number;
  other: number;
}

export interface HealthBarItem {
  id: string;
  label: string;
  percent: number;
  value_label: string;
  meta: string;
  status: 'ok' | 'warn' | 'bad' | string;
}

export interface ZoneStatusItem {
  zone: string;
  total: number;
  healthy: number;
  suspect: number;
  failed: number;
  avg_latency_ms: number;
  status: 'operational' | 'degraded' | 'empty' | string;
}

export interface OverviewData {
  ts: string;
  total_nodes: number;
  healthy_nodes: number;
  nodes_by_role: Record<string, RoleNodeCounts>;
  availability_pct: number;
  sla_status: string;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
  rps: number;
  error_rate: number;
  cpu_percent: number;
  workloads: {
    active: number;
    apps_count: number;
    apps_healthy: number;
    batch_running: number;
    batch_queued: number;
    batch_total: number;
    batch_reachable: boolean;
  };
  open_incidents: SentinelEvent[];
  open_incidents_count: number;
  critical_incidents_count: number;
  warning_incidents_count: number;
  health_bars: HealthBarItem[];
  zones: ZoneStatusItem[];
  active_faults: Array<Record<string, unknown>>;
  active_faults_count: number;
}

export type AssistantTopic = 'status' | 'changes' | 'next' | 'recovery';

export interface ProvenanceItem {
  kind: 'metric' | 'event';
  name?: string;
  value?: unknown;
  id?: string;
  type?: string;
  severity?: string;
  node?: string | null;
  ts?: string;
}

export interface RecoveryApproval {
  action: string;
  method: string;
  endpoint: string;
  target: string;
  scope: string;
  rollback_note: string;
  active_faults_count: number;
  requires_role: Role[];
}

export interface AssistantResponse {
  topic: AssistantTopic;
  title: string;
  text: string;
  event_ids: string[];
  metric_names: string[];
  provenance: ProvenanceItem[];
  approval: RecoveryApproval | null;
  generated_at?: string;
  question?: string;
}

export type AiOrbState = 'idle' | 'thinking' | 'responding' | 'incident' | 'executing';

export type ConnectionMode = 'connecting' | 'live' | 'simulation';

export interface ToastItem {
  id: string;
  title: string;
  message: string;
  tone?: 'violet' | 'green' | 'amber' | 'red';
}

export interface SentinelState {
  nodes: NodeInfo[];
  events: SentinelEvent[];
  metrics: MetricsSummary | null;
  metricsHistory: MetricsSummary[];
  sla: SlaSnapshot | null;
  overview: OverviewData | null;
  connectionMode: ConnectionMode;
  wsConnected: boolean;
  lastUpdatedAt: string | null;
  error: string | null;
}
