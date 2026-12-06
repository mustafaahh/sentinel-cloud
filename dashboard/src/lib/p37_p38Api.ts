import { ApiError, requestJson } from './api.js';
import type {
  AnomalyRecord,
  AuditLogEntry,
  BatchJobRecord,
  BatchJobResultResponse,
  BatchJobTimelineResponse,
  BatchWorkerRecord,
  ExperimentResultFile,
  PlacementConfig,
  PublicStatusResponse,
  ReplayResponse,
  ScheduledJob,
  SchedulerSimulationResponse,
  SecurityPostureResponse,
  SimulateAttackResponse,
  TenantsOverviewResponse,
} from '../types/p37_p38.js';

// --- Batch Jobs (P37) ---

export async function fetchBatchJobs(token: string): Promise<{ jobs: BatchJobRecord[]; count: number }> {
  return requestJson<{ jobs: BatchJobRecord[]; count: number }>('/api/jobs', { token });
}

export async function fetchBatchJob(token: string, jobId: string): Promise<BatchJobRecord> {
  return requestJson<BatchJobRecord>(`/api/jobs/${encodeURIComponent(jobId)}`, { token });
}

export async function createBatchJob(
  token: string,
  payload: { type: string; input: string; reducers: number }
): Promise<BatchJobRecord> {
  return requestJson<BatchJobRecord>('/api/jobs', {
    method: 'POST',
    token,
    body: payload,
  });
}

export async function cancelBatchJob(token: string, jobId: string): Promise<BatchJobRecord> {
  return requestJson<BatchJobRecord>(`/api/jobs/${encodeURIComponent(jobId)}/cancel`, {
    method: 'POST',
    token,
  });
}

export async function retryBatchJob(token: string, jobId: string): Promise<BatchJobRecord> {
  return requestJson<BatchJobRecord>(`/api/jobs/${encodeURIComponent(jobId)}/retry`, {
    method: 'POST',
    token,
  });
}

export async function fetchBatchTimeline(
  token: string,
  jobId: string
): Promise<BatchJobTimelineResponse> {
  return requestJson<BatchJobTimelineResponse>(
    `/api/jobs/${encodeURIComponent(jobId)}/timeline`,
    { token }
  );
}

export async function fetchBatchResult(
  token: string,
  jobId: string
): Promise<BatchJobResultResponse> {
  return requestJson<BatchJobResultResponse>(
    `/api/jobs/${encodeURIComponent(jobId)}/result`,
    { token }
  );
}

export async function fetchBatchWorkers(
  token: string
): Promise<{ workers: BatchWorkerRecord[]; alive_count: number; dead_count: number }> {
  return requestJson<{ workers: BatchWorkerRecord[]; alive_count: number; dead_count: number }>(
    '/api/workers',
    { token }
  );
}

// --- Scheduler Lab (P37) ---

export async function fetchScheduledJobs(
  token: string
): Promise<{ jobs: ScheduledJob[]; count: number }> {
  return requestJson<{ jobs: ScheduledJob[]; count: number }>('/api/schedule/jobs', { token });
}

export async function createScheduledJob(
  token: string,
  payload: { name: string; cpu: number; day: string; slot: string }
): Promise<ScheduledJob> {
  return requestJson<ScheduledJob>('/api/schedule/jobs', {
    method: 'POST',
    token,
    body: payload,
  });
}

export async function deleteScheduledJob(
  token: string,
  jobId: string
): Promise<{ status: string; id: string }> {
  return requestJson<{ status: string; id: string }>(
    `/api/schedule/jobs/${encodeURIComponent(jobId)}`,
    { method: 'DELETE', token }
  );
}

export async function fetchPlacementConfig(token: string): Promise<PlacementConfig> {
  return requestJson<PlacementConfig>('/api/config/placement', { token });
}

export async function updatePlacementConfig(
  token: string,
  payload: { strategy?: string; placement?: string; max_nodes_per_zone?: number }
): Promise<PlacementConfig & { status: string }> {
  return requestJson<PlacementConfig & { status: string }>('/api/config/placement', {
    method: 'POST',
    token,
    body: payload,
  });
}

export async function simulateScheduler(
  token: string,
  algorithm: 'fifo' | 'fair_share' | 'bin_packing'
): Promise<SchedulerSimulationResponse> {
  return requestJson<SchedulerSimulationResponse>('/api/scheduler/simulate', {
    method: 'POST',
    token,
    body: { algorithm },
  });
}

// --- Tenants & SLA (P37) ---

export async function fetchTenantsOverview(token: string): Promise<TenantsOverviewResponse> {
  return requestJson<TenantsOverviewResponse>('/api/tenants', { token });
}

export async function downloadTextReport(
  token: string,
  path: string
): Promise<string> {
  let resp: Response;
  try {
    resp = await fetch(path, {
      headers: token ? { Authorization: `Bearer ${token}` } : {},
    });
  } catch (err) {
    throw new ApiError(0, err instanceof Error ? err.message : 'Controller unreachable', true);
  }
  const text = await resp.text();
  if (!resp.ok) {
    throw new ApiError(resp.status, text || `HTTP ${resp.status}`, false);
  }
  return text;
}

// --- Security Posture, Playbooks & Audit (P38) ---

export async function fetchSecurityPosture(token: string): Promise<SecurityPostureResponse> {
  return requestJson<SecurityPostureResponse>('/api/security/posture', { token });
}

export async function updateSecurityConfig(
  token: string,
  payload: {
    login_lockout?: boolean;
    rate_limiting?: boolean;
    input_validation?: boolean;
    rate_limit_per_s?: Record<string, number>;
    isolated_tenants?: string[];
  }
): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>('/api/config/security', {
    method: 'POST',
    token,
    body: payload,
  });
}

export async function runSecurityPlaybook(
  token: string,
  action: 'lockdown_rate_limits' | 'restore_rate_limits' | 'rotate_tokens' | 'isolate_tenant',
  body?: { tenant?: string; isolate?: boolean; active?: boolean }
): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>(
    `/api/security/playbooks/${encodeURIComponent(action)}`,
    {
      method: 'POST',
      token,
      body: body || {},
    }
  );
}

export async function simulateSecurityAttack(
  token: string,
  attackType: string,
  count = 8
): Promise<SimulateAttackResponse> {
  return requestJson<SimulateAttackResponse>('/api/security/simulate-attack', {
    method: 'POST',
    token,
    body: { attack_type: attackType, count },
  });
}

export async function fetchAuditLog(token: string, limit = 30): Promise<AuditLogEntry[]> {
  return requestJson<AuditLogEntry[]>(`/api/audit?limit=${limit}`, { token });
}

// --- Insights, Anomalies, Replay, Experiments & Public Status (P38) ---

export async function fetchAnomalies(
  token: string
): Promise<{ anomalies: AnomalyRecord[]; count: number }> {
  return requestJson<{ anomalies: AnomalyRecord[]; count: number }>('/api/anomalies', { token });
}

export async function ackAnomaly(token: string, anomalyId: string): Promise<AnomalyRecord> {
  return requestJson<AnomalyRecord>(
    `/api/anomalies/${encodeURIComponent(anomalyId)}/ack`,
    { method: 'POST', token }
  );
}

export async function dismissAnomaly(token: string, anomalyId: string): Promise<AnomalyRecord> {
  return requestJson<AnomalyRecord>(
    `/api/anomalies/${encodeURIComponent(anomalyId)}/dismiss`,
    { method: 'POST', token }
  );
}

export async function fetchReplay(
  token: string,
  fromTs?: number,
  toTs?: number
): Promise<ReplayResponse> {
  const q = new URLSearchParams();
  if (fromTs !== undefined) q.set('from', String(Math.floor(fromTs)));
  if (toTs !== undefined) q.set('to', String(Math.floor(toTs)));
  const qs = q.toString();
  return requestJson<ReplayResponse>(`/api/replay${qs ? `?${qs}` : ''}`, { token });
}

export async function fetchExperimentResults(
  token: string
): Promise<{ files: ExperimentResultFile[]; count: number }> {
  return requestJson<{ files: ExperimentResultFile[]; count: number }>(
    '/api/experiments/results',
    { token }
  );
}

export async function fetchPublicStatus(): Promise<PublicStatusResponse> {
  return requestJson<PublicStatusResponse>('/api/public/status');
}
