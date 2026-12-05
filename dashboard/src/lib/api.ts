import type {
  AssistantResponse,
  AssistantTopic,
  AuthSession,
  MetricsSummary,
  NodeInfo,
  OverviewData,
  SentinelEvent,
  SlaSnapshot,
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

async function requestJson<T>(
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
    throw new ApiError(resp.status, `Controller gateway unavailable (${resp.status})`, true);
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

export async function fetchEvents(token: string, limit = 50): Promise<SentinelEvent[]> {
  return requestJson<SentinelEvent[]>(`/api/events?limit=${limit}`, { token });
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

export function buildWebSocketUrl(token: string): string {
  const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${proto}//${window.location.host}/ws?token=${encodeURIComponent(token)}`;
}
