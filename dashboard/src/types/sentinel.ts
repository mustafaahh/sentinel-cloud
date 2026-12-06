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
  cpu_percent?: number | null;
  memory_mb?: number | null;
  memory_limit_mb?: number | null;
  memory_pct?: number | null;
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
  cache_node?: NodeInfo | null;
  active_faults: ActiveFault[];
  active_faults_count: number;
}

export interface ActiveFault {
  id?: string;
  action: string;
  node?: string | null;
  target_nodes?: string[];
  params?: Record<string, unknown>;
  duration_s?: number;
  seconds_remaining?: number;
  remaining_s?: number;
}

export interface PartitionState {
  active: boolean;
  groups: string[][];
  seconds_remaining?: number;
}

export interface StorageNodeOverview {
  node: string;
  state: string;
  key_count: number;
  stats: {
    node?: string;
    key_count?: number;
    writes?: number;
    ignored_writes?: number;
    syncs?: number;
    keys_pulled?: number;
    keys_pushed?: number;
  };
  error?: string;
}

export interface StorageOverviewResponse {
  nodes: Record<string, StorageNodeOverview>;
  healthy_nodes?: number;
  total_nodes?: number;
  total_keys?: number;
  total_writes?: number;
  total_syncs?: number;
  replication_health_pct?: number;
}

export interface StorageConfig {
  n: number;
  w: number;
  r: number;
  mode: 'strong' | 'relaxed' | string;
}

export interface StorageReplicaValue {
  exists: boolean;
  value?: string | null;
  version?: Record<string, number> | null;
  ts?: number | null;
  deleted?: boolean;
  error?: string;
}

export interface StorageKeyDetailResponse {
  key: string;
  nodes: Record<string, StorageReplicaValue>;
  in_sync: boolean;
}

export interface StorageKeyListItem {
  key: string;
  nodes: string[];
  version?: Record<string, number> | null;
  ts?: number | null;
}

export interface StorageKeysListResponse {
  keys: StorageKeyListItem[];
  count: number;
}

export interface StorageTestOpResponse {
  key?: string;
  storage_key?: string;
  value?: string;
  version?: Record<string, number>;
  ts?: number;
  acks?: number;
  nodes_answered?: string[];
  quorum_met?: boolean;
  quorum_needed?: number;
  stale?: boolean;
  hinted_handoff?: number;
  served_by?: string;
  x_cache?: string;
  error?: string;
  detail?: string;
}

export interface CheckerReport {
  total_ops: number;
  puts: number;
  gets: number;
  uncached_gets?: number;
  cached_gets?: number;
  failed_ops: number;
  stale_reads: number;
  uncached_stale_reads?: number;
  cached_stale_reads?: number;
  total_stale_reads?: number;
  lost_writes: number;
  conflicts: number;
  problems: string[];
}

export interface FsServerStatus {
  server: string;
  zone: string;
  state: 'alive' | 'dead' | string;
  used_bytes: number;
  used?: number;
  chunk_count: number;
  last_seen: number;
}

export interface FsClusterChunk {
  file_name: string;
  planned_replicas: number;
  alive_planned_replicas: number;
  actual_replicas: number;
  locations: string[];
  actual_servers: string[];
}

export interface FsClusterResponse {
  servers: FsServerStatus[];
  alive_count: number;
  dead_count: number;
  replication: number;
  chunk_size_kb: number;
  chunks: Record<string, FsClusterChunk>;
  chunk_replica_counts: Record<string, number>;
  under_replicated_count: number;
  under_replicated_chunks: string[];
}

export interface FsFileSummary {
  name: string;
  size_bytes: number;
  chunk_size_bytes: number;
  chunk_count: number;
  status: string;
  created_at: number;
  committed_at?: number | null;
}

export interface FsFileChunk {
  chunk_id: string;
  id?: string;
  index: number;
  size_bytes: number;
  sha256?: string | null;
  locations: string[];
}

export interface FsFileDetail extends FsFileSummary {
  chunks: FsFileChunk[];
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
  arenaLeaderboard?: {
    leaderboard: Array<Record<string, unknown>>;
    total_players: number;
    site_status: string;
  } | null;
  connectionMode: ConnectionMode;
  wsConnected: boolean;
  lastUpdatedAt: string | null;
  error: string | null;
}
