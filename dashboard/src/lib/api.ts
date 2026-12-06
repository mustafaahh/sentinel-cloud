import type {
  ActiveFault,
  AssistantResponse,
  AssistantTopic,
  AuthSession,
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
  StorageTestOpResponse,
} from '../types/sentinel.js';
import { normalizeRole } from './auth.js';

export class ApiError extends Error {
  status: number;
  isUnauthorized: boolean;
  isUnreachable: boolean;

  constructor(status: number, message: string, isUnreachable = false) {
    super(message);
    this.status = status;
    this.isUnauthorized = status === 401;
    this.isUnreachable = isUnreachable;
  }
}

export async function requestJson<T>(
  path: string,
  options: { method?: string; token?: string; body?: unknown } = {}
): Promise<T> {
  const headers: Record<string, string> = {};
  if (options.token) {
    headers.Authorization = `Bearer ${options.token}`;
  }
  if (options.body !== undefined) {
    headers['Content-Type'] = 'application/json';
  }

  let resp: Response;
  try {
    resp = await fetch(path, {
      method: options.method || 'GET',
      headers,
      body: options.body !== undefined ? JSON.stringify(options.body) : undefined,
    });
  } catch (err) {
    throw new ApiError(0, err instanceof Error ? err.message : 'Controller unreachable', true);
  }

  if (resp.status === 502 || resp.status === 503 || resp.status === 504) {
    const text = await resp.text().catch(() => '');
    let parsed: unknown = null;
    if (text) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = null;
      }
    }
    const isQuorumError =
      parsed && typeof parsed === 'object' && ('quorum_met' in parsed || 'error' in parsed);
    if (!isQuorumError) {
      throw new ApiError(resp.status, `Controller gateway unavailable (${resp.status})`, true);
    }
    const detail =
      'detail' in (parsed as Record<string, unknown>)
        ? String((parsed as { detail: unknown }).detail)
        : `HTTP ${resp.status}`;
    throw new ApiError(resp.status, detail, false);
  }

  const text = await resp.text();
  let parsed: unknown = null;
  if (text) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = { detail: text };
    }
  }

  if (!resp.ok) {
    const detail =
      parsed && typeof parsed === 'object' && 'detail' in parsed
        ? String((parsed as { detail: unknown }).detail)
        : `HTTP ${resp.status}`;
    throw new ApiError(resp.status, detail, false);
  }

  return parsed as T;
}

export async function loginWithPassword(username: string, password: string): Promise<AuthSession> {
  const res = await requestJson<{
    access_token?: string;
    token?: string;
    username: string;
    role: string;
    expires_in?: number;
  }>('/api/auth/login', {
    method: 'POST',
    body: { username, password },
  });
  const token = res.access_token || res.token || '';
  return {
    token,
    username: res.username,
    role: normalizeRole(res.role),
    expiresAt: res.expires_in ? Math.floor(Date.now() / 1000) + res.expires_in : undefined,
    simulationDemo: false,
  };
}

export async function fetchOverview(token: string): Promise<OverviewData> {
  return requestJson<OverviewData>('/api/overview', { token });
}

export async function fetchNodes(token: string): Promise<NodeInfo[]> {
  return requestJson<NodeInfo[]>('/api/nodes', { token });
}

export async function killNode(token: string, name: string): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>(`/api/nodes/${encodeURIComponent(name)}/kill`, {
    method: 'POST',
    token,
  });
}

export async function fetchEvents(token: string, limit = 50): Promise<SentinelEvent[]> {
  return requestJson<SentinelEvent[]>(`/api/events?limit=${limit}`, { token });
}

export async function acknowledgeIncidents(
  token: string,
  payload: { event_id?: string; all?: boolean }
): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>('/api/events/acknowledge', {
    method: 'POST',
    token,
    body: payload,
  });
}

export async function fetchMetricsSummary(token: string): Promise<MetricsSummary> {
  return requestJson<MetricsSummary>('/api/metrics/summary', { token });
}

export async function fetchMetricsHistory(token: string, seconds = 120): Promise<MetricsSummary[]> {
  return requestJson<MetricsSummary[]>(`/api/metrics/history?seconds=${seconds}`, { token });
}

export async function fetchSla(token: string): Promise<SlaSnapshot> {
  return requestJson<SlaSnapshot>('/api/sla', { token });
}

export async function fetchAssistantExplain(
  token: string,
  topic: AssistantTopic,
  question?: string
): Promise<AssistantResponse> {
  const qs = new URLSearchParams({ topic });
  if (question && question.trim()) {
    qs.set('question', question.trim());
  }
  return requestJson<AssistantResponse>(`/api/assistant/explain?${qs.toString()}`, { token });
}

export async function fetchChaosActive(token: string): Promise<ActiveFault[]> {
  return requestJson<ActiveFault[]>('/api/chaos/active', { token });
}

export async function triggerChaosAction(
  token: string,
  action: string,
  payload: Record<string, unknown> = {}
): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>(`/api/chaos/${encodeURIComponent(action)}`, {
    method: 'POST',
    token,
    body: payload,
  });
}

export async function resetDemo(token: string): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>('/api/demo/reset', {
    method: 'POST',
    token,
  });
}

export async function fetchPartitionState(token: string): Promise<PartitionState> {
  return requestJson<PartitionState>('/api/partition', { token });
}

export async function fetchStorageOverview(token: string): Promise<StorageOverviewResponse> {
  return requestJson<StorageOverviewResponse>('/api/storage/overview', { token });
}

export async function fetchStorageConfig(token: string): Promise<StorageConfig> {
  return requestJson<StorageConfig>('/api/config/storage', { token });
}

export async function updateStorageConfig(
  token: string,
  cfg: Partial<StorageConfig>
): Promise<StorageConfig> {
  return requestJson<StorageConfig>('/api/config/storage', {
    method: 'POST',
    token,
    body: cfg,
  });
}

export async function fetchStorageKeys(token: string): Promise<StorageKeysListResponse> {
  return requestJson<StorageKeysListResponse>('/api/storage/keys', { token });
}

export async function fetchStorageKeyDetail(
  token: string,
  key: string
): Promise<StorageKeyDetailResponse> {
  return requestJson<StorageKeyDetailResponse>(
    `/api/storage/key/${encodeURIComponent(key)}`,
    { token }
  );
}

export async function testWriteStorage(
  token: string,
  key: string,
  value: string
): Promise<{ status: number; data: StorageTestOpResponse }> {
  const resp = await fetch('/api/storage/test-write', {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({ key, value }),
  });
  const data = (await resp.json().catch(() => ({}))) as StorageTestOpResponse;
  if (resp.status === 401) throw new ApiError(401, 'Unauthorized', false);
  return { status: resp.status, data };
}

export async function testReadStorage(
  token: string,
  key: string
): Promise<{ status: number; data: StorageTestOpResponse }> {
  const resp = await fetch(`/api/storage/test-read?key=${encodeURIComponent(key)}`, {
    headers: { Authorization: `Bearer ${token}` },
  });
  const data = (await resp.json().catch(() => ({}))) as StorageTestOpResponse;
  if (resp.status === 401) throw new ApiError(401, 'Unauthorized', false);
  return { status: resp.status, data };
}

export async function fetchCheckerReport(token: string): Promise<CheckerReport> {
  return requestJson<CheckerReport>('/api/checker/report', { token });
}

export async function resetChecker(token: string): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>('/api/checker/reset', {
    method: 'POST',
    token,
  });
}

export async function fetchFsCluster(token: string): Promise<FsClusterResponse> {
  return requestJson<FsClusterResponse>('/api/fs/cluster', { token });
}

export async function fetchFsFiles(
  token: string
): Promise<{ files: FsFileSummary[]; count: number }> {
  return requestJson<{ files: FsFileSummary[]; count: number }>('/api/fs/files', { token });
}

export async function fetchFsFileDetail(token: string, name: string): Promise<FsFileDetail> {
  const safePath = name
    .split('/')
    .map((p) => encodeURIComponent(p))
    .join('/');
  return requestJson<FsFileDetail>(`/api/fs/files/${safePath}`, { token });
}

export async function uploadFsFile(
  token: string,
  file: File,
  remoteName?: string
): Promise<Record<string, unknown>> {
  const form = new FormData();
  const targetName = (remoteName || file.name).trim().replace(/^\/+/, '');
  form.append('name', targetName);
  form.append('file', file, file.name);
  const resp = await fetch('/api/fs/upload', {
    method: 'POST',
    headers: { Authorization: `Bearer ${token}` },
    body: form,
  });
  const text = await resp.text();
  let parsed: Record<string, unknown> = {};
  try {
    parsed = text ? (JSON.parse(text) as Record<string, unknown>) : {};
  } catch {
    parsed = { detail: text };
  }
  if (!resp.ok) {
    throw new ApiError(resp.status, String(parsed.detail || `HTTP ${resp.status}`), false);
  }
  return parsed;
}

export async function downloadFsFileBlob(
  token: string,
  name: string
): Promise<{ blob: Blob; sha256: string | null }> {
  const safePath = name
    .split('/')
    .map((p) => encodeURIComponent(p))
    .join('/');
  const resp = await fetch(`/api/fs/download/${safePath}`, {
    headers: { Authorization: `Bearer ${token}` },
  });
  if (!resp.ok) {
    throw new ApiError(resp.status, `Download failed (HTTP ${resp.status})`, false);
  }
  const sha256 = resp.headers.get('X-Sha256');
  const blob = await resp.blob();
  return { blob, sha256 };
}

export async function deleteFsFile(token: string, name: string): Promise<Record<string, unknown>> {
  const safePath = name
    .split('/')
    .map((p) => encodeURIComponent(p))
    .join('/');
  return requestJson<Record<string, unknown>>(`/api/fs/files/${safePath}`, {
    method: 'DELETE',
    token,
  });
}

export async function restartChunkServers(token: string): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>('/api/fs/restart-servers', {
    method: 'POST',
    token,
  });
}

export function buildWebSocketUrl(token: string): string {
  const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${proto}//${window.location.host}/ws?token=${encodeURIComponent(token)}`;
}
