export interface PublicLanAddress {
  ip: string;
  gateway_port: number;
  gateway_url: string;
  vote_url: string;
  arena_url: string;
  status_url: string;
  source: string;
}

export interface SampleSiteInfo {
  name: string;
  title: string;
  desc: string;
  available: string;
}

export interface HostedAppContainer {
  name: string;
  zone: string;
  state: string;
  last_latency_ms: number;
}

export interface HostedAppRecord {
  name: string;
  replicas: number;
  desired_replicas: number;
  healthy_replicas: number;
  source: string;
  stack?: string;
  port?: number;
  deploy_type?: string;
  mem_limit_mb?: number | null;
  cpu_limit?: number | null;
  image: string;
  created_at: string;
  autoscale: boolean;
  version: number;
  sample?: string | null;
  url: string;
  host_url: string;
  path_url: string;
  containers: HostedAppContainer[];
}

export interface AppReleaseRecord {
  id: string;
  app_name: string;
  version: number;
  action: 'deploy' | 'scale' | 'rollback' | 'autoscale' | string;
  source: string;
  stack?: string;
  port?: number;
  deploy_type?: string;
  image: string;
  replicas: number;
  status: string;
  timestamp: string;
  ts_epoch: number;
  sample?: string | null;
  snapshot_path?: string | null;
  note?: string;
}

export interface VoteReplicaInfo {
  node: string;
  label: string;
  zone: string;
  state: string;
  reachable: boolean;
  latency_ms: number;
  key_count: number;
  writes: number;
}

export interface VoteLabResults {
  poll: string;
  question: string;
  options: string[];
  counts: Record<string, number>;
  total: number;
  acks: number;
  nodes_answered: string[];
  quorum_met: boolean;
  stale?: boolean;
  served_by?: string;
  bots_enabled: boolean;
  bots_cast: number;
  active_batches: number;
  storage_config: { n: number; w: number; r: number; mode: string };
  partition: { active: boolean; groups: string[][]; seconds_remaining?: number };
  replicas: VoteReplicaInfo[];
}

export interface VoteIntegrityReport {
  poll: string;
  intended: number;
  stored: number;
  lost: number;
  duplicates_rejected: number;
  pending: number;
  storage_nodes_answered?: number;
}

export interface ArenaPlayer {
  player_id: string;
  handle: string;
  score: number;
  attempts: number;
  blocked: number;
  impact: number;
  pressure_seconds: number;
  fairness_rejected: number;
  joined_at: number;
  rank: number;
}

export interface ArenaStatusResponse {
  site_status: 'holding' | 'under pressure' | string;
  total_attempts: number;
  total_blocked: number;
  blocked_pct: number;
  real_user_p95_ms: number;
  p95_target_ms: number;
  availability_pct: number;
  recent_availability_pct?: number;
  active_players: number;
  total_players: number;
  fairness_limit_per_s: number;
  by_type: Record<string, { attempts: number; blocked: number }>;
}

export interface ArenaLeaderboardResponse {
  leaderboard: ArenaPlayer[];
  total_players: number;
  site_status: string;
}

export interface ArenaSimulateResponse {
  scenario: string;
  count: number;
  blocked: number;
  allowed: number;
  player: ArenaPlayer;
  status: ArenaStatusResponse;
  leaderboard: ArenaLeaderboardResponse;
  logs: string[];
}

export interface AutoscaleConfig {
  scale_up_cpu: number;
  scale_down_cpu: number;
  up_window_s: number;
  down_window_s: number;
  cooldown_s: number;
  mode: 'reactive' | 'predictive' | string;
  min_replicas: number;
  max_replicas: number;
  horizon_s: number;
  slope_window_s: number;
  desired_replicas: number;
  current_replicas: number;
  placement?: string;
}

export interface ForecastPoint {
  timestamp: number;
  time_iso: string;
  rps: number;
  cpu: number;
  ema_rps: number;
  slope_rps: number;
  forecast_rps: number;
  predicted_cpu: number;
  lower_rps: number;
  upper_rps: number;
  lower_cpu: number;
  upper_cpu: number;
  actual_rps?: number;
  actual_cpu?: number;
  lower?: number;
  upper?: number;
  slope?: number;
  horizon_s?: number;
}

export interface AutoscaleSimulateResponse {
  additional_vcpu: number;
  additional_memory_gb: number;
  cost_tolerance_pct: number;
  baseline_cpu_pct: number;
  projected_peak_cpu_pct: number;
  headroom_pct: number;
  estimated_cost_delta_pct: number;
  within_cost_tolerance: boolean;
  recommended_replicas: number;
  recommended_mode: string;
  recommendations: Array<{
    pool: string;
    action: string;
    priority: string;
  }>;
}

export interface AutoscaleRampResponse {
  status: string;
  duration_s: number;
  start_rps: number;
  peak_rps: number;
}
