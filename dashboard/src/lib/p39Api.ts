import { ApiError, requestJson } from './api.js';
import type {
  AppReleaseRecord,
  ArenaLeaderboardResponse,
  ArenaSimulateResponse,
  ArenaStatusResponse,
  AutoscaleConfig,
  AutoscaleRampResponse,
  AutoscaleSimulateResponse,
  ForecastPoint,
  HostedAppRecord,
  PublicLanAddress,
  SampleSiteInfo,
  VoteIntegrityReport,
  VoteLabResults,
} from '../types/p39.js';

export async function fetchLanAddress(): Promise<PublicLanAddress> {
  return requestJson<PublicLanAddress>('/api/public/lan-address');
}

// --- One-Click Deploy (P31 + P39) ---

export async function fetchHostedApps(token: string): Promise<HostedAppRecord[]> {
  return requestJson<HostedAppRecord[]>('/api/apps', { token });
}

export async function fetchAppSamples(token: string): Promise<{ samples: SampleSiteInfo[] }> {
  return requestJson<{ samples: SampleSiteInfo[] }>('/api/apps/samples', { token });
}

export async function fetchAppReleases(
  token: string,
  name?: string
): Promise<{ releases: AppReleaseRecord[]; count: number }> {
  const qs = name ? `?name=${encodeURIComponent(name)}` : '';
  return requestJson<{ releases: AppReleaseRecord[]; count: number }>(`/api/apps/releases${qs}`, { token });
}

export async function deployHostedApp(
  token: string,
  payload: {
    name: string;
    replicas: number;
    autoscale: boolean;
    sample?: string;
    image?: string;
    zipFile?: File | null;
    type?: 'static' | 'auto_detect';
  }
): Promise<HostedAppRecord> {
  if (payload.zipFile) {
    const fd = new FormData();
    fd.append('name', payload.name);
    fd.append('replicas', String(payload.replicas));
    fd.append('autoscale', String(payload.autoscale));
    if (payload.type) {
      fd.append('type', payload.type);
    }
    fd.append('file', payload.zipFile);
    let resp: Response;
    try {
      resp = await fetch('/api/apps', {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}` },
        body: fd,
      });
    } catch (err) {
      throw new ApiError(0, err instanceof Error ? err.message : 'Controller unreachable', true);
    }
    const text = await resp.text();
    let parsed: Record<string, unknown> = {};
    try {
      parsed = JSON.parse(text) as Record<string, unknown>;
    } catch {
      parsed = { detail: text };
    }
    if (!resp.ok) {
      throw new ApiError(resp.status, String(parsed.detail || `HTTP ${resp.status}`), false);
    }
    return parsed as unknown as HostedAppRecord;
  }

  return requestJson<HostedAppRecord>('/api/apps', {
    method: 'POST',
    token,
    body: {
      name: payload.name,
      replicas: payload.replicas,
      autoscale: payload.autoscale,
      ...(payload.sample ? { sample: payload.sample } : {}),
      ...(payload.image ? { image: payload.image } : {}),
    },
  });
}

export async function killAppReplica(
  token: string,
  name: string,
  replica?: string
): Promise<{ status: string; app: string; replica: string }> {
  return requestJson<{ status: string; app: string; replica: string }>(
    `/api/apps/${encodeURIComponent(name)}/kill-replica`,
    { method: 'POST', token, body: replica ? { replica } : {} }
  );
}

export async function scaleHostedApp(
  token: string,
  name: string,
  replicas: number
): Promise<HostedAppRecord> {
  return requestJson<HostedAppRecord>(`/api/apps/${encodeURIComponent(name)}/scale`, {
    method: 'POST',
    token,
    body: { replicas },
  });
}

export async function deleteHostedApp(
  token: string,
  name: string
): Promise<{ status: string; name: string }> {
  return requestJson<{ status: string; name: string }>(`/api/apps/${encodeURIComponent(name)}`, {
    method: 'DELETE',
    token,
  });
}

export async function setHostedAppAutoscale(
  token: string,
  name: string,
  autoscale: boolean
): Promise<HostedAppRecord> {
  return requestJson<HostedAppRecord>(`/api/apps/${encodeURIComponent(name)}/autoscale`, {
    method: 'POST',
    token,
    body: { autoscale },
  });
}

export async function rollbackHostedApp(
  token: string,
  name: string,
  payload: { release_id?: string; version?: number }
): Promise<HostedAppRecord & { rolled_back_to_version?: number }> {
  return requestJson<HostedAppRecord & { rolled_back_to_version?: number }>(
    `/api/apps/${encodeURIComponent(name)}/rollback`,
    { method: 'POST', token, body: payload }
  );
}

// --- Live Vote & Consensus Lab (P32 + P39) ---

export async function fetchVoteResults(token: string, poll = 'demo'): Promise<VoteLabResults> {
  return requestJson<VoteLabResults>(`/api/vote/results?poll=${encodeURIComponent(poll)}`, { token });
}

export async function fetchVoteIntegrity(token: string, poll = 'demo'): Promise<VoteIntegrityReport> {
  return requestJson<VoteIntegrityReport>(`/api/vote/integrity?poll=${encodeURIComponent(poll)}`, { token });
}

export async function castVoteBatch(
  token: string,
  payload: { poll?: string; count?: number; retry_window_s?: number } = {}
): Promise<{ status: string; poll: string; count: number; batch_id: string }> {
  return requestJson<{ status: string; poll: string; count: number; batch_id: string }>('/api/vote/cast-batch', {
    method: 'POST',
    token,
    body: { poll: payload.poll ?? 'demo', count: payload.count ?? 50, retry_window_s: payload.retry_window_s ?? 120 },
  });
}

export async function setVoteBots(
  token: string,
  payload: { poll?: string; enabled: boolean; rate_per_s?: number }
): Promise<{ bots_enabled: boolean; bots_cast: number; poll: string }> {
  return requestJson<{ bots_enabled: boolean; bots_cast: number; poll: string }>('/api/vote/bots', {
    method: 'POST',
    token,
    body: { poll: payload.poll ?? 'demo', enabled: payload.enabled, rate_per_s: payload.rate_per_s ?? 4 },
  });
}

export async function breakVoteStorage(token: string, duration_s = 15): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>('/api/vote/break-storage', {
    method: 'POST',
    token,
    body: { duration_s },
  });
}

export async function restoreVoteStorage(token: string): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>('/api/vote/restore', {
    method: 'POST',
    token,
  });
}

export async function resetVoteIntegrity(token: string, poll = 'demo'): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>(`/api/vote/reset?poll=${encodeURIComponent(poll)}`, {
    method: 'POST',
    token,
  });
}

// --- Attack Arena (P33 + P39) ---

export async function fetchArenaStatus(token: string): Promise<ArenaStatusResponse> {
  return requestJson<ArenaStatusResponse>('/api/arena/status', { token });
}

export async function fetchArenaLeaderboard(token: string, limit = 10): Promise<ArenaLeaderboardResponse> {
  return requestJson<ArenaLeaderboardResponse>(`/api/arena/leaderboard?limit=${limit}`, { token });
}

export async function simulateArenaScenario(
  token: string,
  payload: { scenario: string; count?: number; handle?: string }
): Promise<ArenaSimulateResponse> {
  return requestJson<ArenaSimulateResponse>('/api/arena/simulate', {
    method: 'POST',
    token,
    body: { scenario: payload.scenario, count: payload.count ?? 12, handle: payload.handle },
  });
}

export async function resetArena(token: string): Promise<{ status: string }> {
  return requestJson<{ status: string }>('/api/arena/reset', {
    method: 'POST',
    token,
  });
}

// --- Predictive Scaling (P13 + P39) ---

export async function fetchAutoscaleConfig(token: string): Promise<AutoscaleConfig> {
  return requestJson<AutoscaleConfig>('/api/config/autoscale', { token });
}

export async function updateAutoscaleConfig(
  token: string,
  payload: Partial<AutoscaleConfig>
): Promise<AutoscaleConfig & { status: string }> {
  return requestJson<AutoscaleConfig & { status: string }>('/api/config/autoscale', {
    method: 'POST',
    token,
    body: payload,
  });
}

export async function fetchAutoscaleForecast(token: string): Promise<ForecastPoint[]> {
  return requestJson<ForecastPoint[]>('/api/autoscale/forecast', { token });
}

export async function simulateAutoscaleCapacity(
  token: string,
  payload: { additional_vcpu: number; additional_memory_gb: number; cost_tolerance_pct: number }
): Promise<AutoscaleSimulateResponse> {
  return requestJson<AutoscaleSimulateResponse>('/api/autoscale/simulate', {
    method: 'POST',
    token,
    body: payload,
  });
}

export async function startAutoscaleRamp(
  token: string,
  payload: { duration_s?: number; start_rps?: number; peak_rps?: number } = {}
): Promise<AutoscaleRampResponse> {
  return requestJson<AutoscaleRampResponse>('/api/autoscale/ramp', {
    method: 'POST',
    token,
    body: {
      duration_s: payload.duration_s ?? 20,
      start_rps: payload.start_rps ?? 20,
      peak_rps: payload.peak_rps ?? 220,
    },
  });
}
