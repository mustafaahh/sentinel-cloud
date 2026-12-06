import type {
  MetricsSummary,
  NodeInfo,
  OverviewData,
  SentinelEvent,
  SentinelState,
  SlaSnapshot,
} from '../types/sentinel.js';
import {
  SAMPLE_EVENTS,
  SAMPLE_METRICS,
  SAMPLE_METRICS_HISTORY,
  SAMPLE_NODES,
  SAMPLE_OVERVIEW,
  SAMPLE_SLA,
} from '../lib/sampleData.js';

export type SentinelAction =
  | {
      type: 'HYDRATE_LIVE';
      payload: {
        nodes: NodeInfo[];
        events: SentinelEvent[];
        metrics: MetricsSummary | null;
        metricsHistory: MetricsSummary[];
        sla: SlaSnapshot | null;
        overview: OverviewData | null;
      };
    }
  | { type: 'ENTER_SIMULATION'; error?: string }
  | { type: 'WS_STATUS'; connected: boolean }
  | { type: 'WS_SNAPSHOT'; nodes: NodeInfo[]; events: SentinelEvent[] }
  | { type: 'WS_EVENT'; event: SentinelEvent }
  | { type: 'WS_NODE'; node: NodeInfo }
  | { type: 'UPDATE_OVERVIEW'; overview: OverviewData }
  | { type: 'UPDATE_METRICS'; metrics: MetricsSummary; history?: MetricsSummary[] }
  | { type: 'UPDATE_SLA'; sla: SlaSnapshot }
  | {
      type: 'WS_ARENA_LEADERBOARD';
      payload: {
        leaderboard: Array<Record<string, unknown>>;
        total_players: number;
        site_status: string;
      };
    }
  | { type: 'SET_ERROR'; error: string | null }
  | { type: 'RESET_STORE' };

export const INITIAL_SENTINEL_STATE: SentinelState = {
  nodes: [],
  events: [],
  metrics: null,
  metricsHistory: [],
  sla: null,
  overview: null,
  arenaLeaderboard: null,
  connectionMode: 'connecting',
  wsConnected: false,
  lastUpdatedAt: null,
  error: null,
};

function upsertNode(nodes: NodeInfo[], incoming: NodeInfo): NodeInfo[] {
  const idx = nodes.findIndex((n) => n.name === incoming.name);
  if (incoming.state === 'removed') {
    return idx >= 0 ? nodes.filter((n) => n.name !== incoming.name) : nodes;
  }
  if (idx === -1) {
    return [...nodes, incoming].sort((a, b) => a.name.localeCompare(b.name));
  }
  const next = [...nodes];
  next[idx] = incoming;
  return next;
}

function mergeEvents(existing: SentinelEvent[], incoming: SentinelEvent[], limit = 200): SentinelEvent[] {
  const seen = new Set<string>();
  const combined: SentinelEvent[] = [];
  for (const evt of [...incoming, ...existing]) {
    if (!evt || !evt.id || seen.has(evt.id)) continue;
    seen.add(evt.id);
    combined.push(evt);
    if (combined.length >= limit) break;
  }
  return combined;
}

export function sentinelReducer(state: SentinelState, action: SentinelAction): SentinelState {
  switch (action.type) {
    case 'HYDRATE_LIVE': {
      const incomingEvents = [...action.payload.events];
      return {
        ...state,
        nodes: [...action.payload.nodes].sort((a, b) => a.name.localeCompare(b.name)),
        events: incomingEvents,
        metrics: action.payload.metrics,
        metricsHistory: action.payload.metricsHistory,
        sla: action.payload.sla,
        overview: action.payload.overview,
        connectionMode: 'live',
        lastUpdatedAt: new Date().toISOString(),
        error: null,
      };
    }
    case 'ENTER_SIMULATION': {
      return {
        ...state,
        nodes: [...SAMPLE_NODES],
        events: [...SAMPLE_EVENTS],
        metrics: { ...SAMPLE_METRICS },
        metricsHistory: [...SAMPLE_METRICS_HISTORY],
        sla: { ...SAMPLE_SLA },
        overview: { ...SAMPLE_OVERVIEW },
        connectionMode: 'simulation',
        wsConnected: false,
        lastUpdatedAt: new Date().toISOString(),
        error: action.error ?? null,
      };
    }
    case 'WS_STATUS': {
      return {
        ...state,
        wsConnected: action.connected,
        connectionMode: action.connected ? 'live' : state.connectionMode,
      };
    }
    case 'WS_SNAPSHOT': {
      const sortedEvents = [...action.nodes].sort((a, b) => a.name.localeCompare(b.name));
      const reversedEvents = [...action.events].reverse();
      return {
        ...state,
        nodes: sortedEvents,
        events: mergeEvents([], reversedEvents),
        wsConnected: true,
        connectionMode: 'live',
        lastUpdatedAt: new Date().toISOString(),
        error: null,
      };
    }
    case 'WS_EVENT': {
      return {
        ...state,
        events: mergeEvents(state.events, [action.event]),
        connectionMode: 'live',
        lastUpdatedAt: new Date().toISOString(),
      };
    }
    case 'WS_NODE': {
      return {
        ...state,
        nodes: upsertNode(state.nodes, action.node),
        connectionMode: 'live',
        lastUpdatedAt: new Date().toISOString(),
      };
    }
    case 'UPDATE_OVERVIEW': {
      return {
        ...state,
        overview: action.overview,
        connectionMode: 'live',
        lastUpdatedAt: new Date().toISOString(),
        error: null,
      };
    }
    case 'UPDATE_METRICS': {
      const nextHist = action.history ?? [...state.metricsHistory.slice(-119), action.metrics];
      return {
        ...state,
        metrics: action.metrics,
        metricsHistory: nextHist,
      };
    }
    case 'UPDATE_SLA': {
      return {
        ...state,
        sla: action.sla,
      };
    }
    case 'WS_ARENA_LEADERBOARD': {
      return {
        ...state,
        arenaLeaderboard: action.payload,
        lastUpdatedAt: new Date().toISOString(),
      };
    }
    case 'SET_ERROR': {
      return {
        ...state,
        error: action.error,
      };
    }
    case 'RESET_STORE': {
      return { ...INITIAL_SENTINEL_STATE };
    }
    default:
      return state;
  }
}

export function createWsReconnectDelay(attempt: number, maxMs = 10_000): number {
  const safeAttempt = Math.max(0, Math.floor(attempt));
  return Math.min(maxMs, 1000 * Math.pow(2, safeAttempt));
}

export interface WsLike {
  onopen: ((ev: unknown) => void) | null;
  onmessage: ((ev: { data: string }) => void) | null;
  onerror: ((ev: unknown) => void) | null;
  onclose: ((ev: { code?: number }) => void) | null;
  close(): void;
}

export interface SentinelWsOptions {
  url: string;
  createSocket?: (url: string) => WsLike;
  onAction: (action: SentinelAction) => void;
  onUnauthorized?: () => void;
  onReconnectExhausted?: () => void;
  maxRetriesBeforeSimulation?: number;
}

export class SentinelWsClient {
  private url: string;
  private createSocket: (url: string) => WsLike;
  private onAction: (action: SentinelAction) => void;
  private onUnauthorized?: () => void;
  private onReconnectExhausted?: () => void;
  private maxRetriesBeforeSimulation: number;
  private socket: WsLike | null = null;
  private retryTimer: ReturnType<typeof setTimeout> | null = null;
  private disposed = false;
  private attempt = 0;

  constructor(options: SentinelWsOptions) {
    this.url = options.url;
    this.createSocket = options.createSocket ?? ((u) => new WebSocket(u) as unknown as WsLike);
    this.onAction = options.onAction;
    this.onUnauthorized = options.onUnauthorized;
    this.onReconnectExhausted = options.onReconnectExhausted;
    this.maxRetriesBeforeSimulation = options.maxRetriesBeforeSimulation ?? 2;
  }

  connect(): void {
    if (this.disposed) return;
    this.clearTimer();
    try {
      const ws = this.createSocket(this.url);
      this.socket = ws;

      ws.onopen = () => {
        if (this.disposed) return;
        this.attempt = 0;
        this.onAction({ type: 'WS_STATUS', connected: true });
      };

      ws.onmessage = (ev) => {
        if (this.disposed) return;
        try {
          const msg = JSON.parse(ev.data) as { type?: string; payload?: unknown };
          if (msg.type === 'snapshot' && msg.payload && typeof msg.payload === 'object') {
            const p = msg.payload as { nodes?: NodeInfo[]; events?: SentinelEvent[] };
            this.onAction({
              type: 'WS_SNAPSHOT',
              nodes: Array.isArray(p.nodes) ? p.nodes : [],
              events: Array.isArray(p.events) ? p.events : [],
            });
          } else if (msg.type === 'event' && msg.payload) {
            this.onAction({ type: 'WS_EVENT', event: msg.payload as SentinelEvent });
          } else if (msg.type === 'node' && msg.payload) {
            this.onAction({ type: 'WS_NODE', node: msg.payload as NodeInfo });
          } else if (msg.type === 'arena_leaderboard' && msg.payload && typeof msg.payload === 'object') {
            this.onAction({
              type: 'WS_ARENA_LEADERBOARD',
              payload: msg.payload as {
                leaderboard: Array<Record<string, unknown>>;
                total_players: number;
                site_status: string;
              },
            });
          }
        } catch {
          // Ignore malformed frame
        }
      };

      ws.onerror = () => {
        // Close event handles reconnect
      };

      ws.onclose = (ev) => {
        if (this.disposed) return;
        this.onAction({ type: 'WS_STATUS', connected: false });
        if (ev?.code === 1008) {
          this.onUnauthorized?.();
          return;
        }
        this.scheduleReconnect();
      };
    } catch {
      this.scheduleReconnect();
    }
  }

  private scheduleReconnect(): void {
    if (this.disposed) return;
    if (this.attempt >= this.maxRetriesBeforeSimulation) {
      this.onReconnectExhausted?.();
    }
    const delay = createWsReconnectDelay(this.attempt);
    this.attempt += 1;
    this.clearTimer();
    this.retryTimer = setTimeout(() => {
      this.connect();
    }, delay);
  }

  private clearTimer(): void {
    if (this.retryTimer !== null) {
      clearTimeout(this.retryTimer);
      this.retryTimer = null;
    }
  }

  dispose(): void {
    this.disposed = true;
    this.clearTimer();
    if (this.socket) {
      try {
        this.socket.close();
      } catch {
        // Ignore
      }
      this.socket = null;
    }
  }
}
