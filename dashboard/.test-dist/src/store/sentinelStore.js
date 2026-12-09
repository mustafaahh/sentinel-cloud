import { SAMPLE_EVENTS, SAMPLE_METRICS, SAMPLE_METRICS_HISTORY, SAMPLE_NODES, SAMPLE_OVERVIEW, SAMPLE_SLA, } from '../lib/sampleData.js';
export const INITIAL_SENTINEL_STATE = {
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
function upsertNode(nodes, incoming) {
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
function mergeEvents(existing, incoming, limit = 200) {
    const seen = new Set();
    const combined = [];
    for (const evt of [...incoming, ...existing]) {
        if (!evt || !evt.id || seen.has(evt.id))
            continue;
        seen.add(evt.id);
        combined.push(evt);
        if (combined.length >= limit)
            break;
    }
    return combined;
}
export function sentinelReducer(state, action) {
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
export function createWsReconnectDelay(attempt, maxMs = 10_000) {
    const safeAttempt = Math.max(0, Math.floor(attempt));
    return Math.min(maxMs, 1000 * Math.pow(2, safeAttempt));
}
export class SentinelWsClient {
    url;
    createSocket;
    onAction;
    onUnauthorized;
    onReconnectExhausted;
    maxRetriesBeforeSimulation;
    socket = null;
    retryTimer = null;
    disposed = false;
    attempt = 0;
    constructor(options) {
        this.url = options.url;
        this.createSocket = options.createSocket ?? ((u) => new WebSocket(u));
        this.onAction = options.onAction;
        this.onUnauthorized = options.onUnauthorized;
        this.onReconnectExhausted = options.onReconnectExhausted;
        this.maxRetriesBeforeSimulation = options.maxRetriesBeforeSimulation ?? 2;
    }
    connect() {
        if (this.disposed)
            return;
        this.clearTimer();
        try {
            const ws = this.createSocket(this.url);
            this.socket = ws;
            ws.onopen = () => {
                if (this.disposed)
                    return;
                this.attempt = 0;
                this.onAction({ type: 'WS_STATUS', connected: true });
            };
            ws.onmessage = (ev) => {
                if (this.disposed)
                    return;
                try {
                    const msg = JSON.parse(ev.data);
                    if (msg.type === 'snapshot' && msg.payload && typeof msg.payload === 'object') {
                        const p = msg.payload;
                        this.onAction({
                            type: 'WS_SNAPSHOT',
                            nodes: Array.isArray(p.nodes) ? p.nodes : [],
                            events: Array.isArray(p.events) ? p.events : [],
                        });
                    }
                    else if (msg.type === 'event' && msg.payload) {
                        this.onAction({ type: 'WS_EVENT', event: msg.payload });
                    }
                    else if (msg.type === 'node' && msg.payload) {
                        this.onAction({ type: 'WS_NODE', node: msg.payload });
                    }
                    else if (msg.type === 'arena_leaderboard' && msg.payload && typeof msg.payload === 'object') {
                        this.onAction({
                            type: 'WS_ARENA_LEADERBOARD',
                            payload: msg.payload,
                        });
                    }
                }
                catch {
                    // Ignore malformed frame
                }
            };
            ws.onerror = () => {
                // Close event handles reconnect
            };
            ws.onclose = (ev) => {
                if (this.disposed)
                    return;
                this.onAction({ type: 'WS_STATUS', connected: false });
                if (ev?.code === 1008) {
                    this.onUnauthorized?.();
                    return;
                }
                this.scheduleReconnect();
            };
        }
        catch {
            this.scheduleReconnect();
        }
    }
    scheduleReconnect() {
        if (this.disposed)
            return;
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
    clearTimer() {
        if (this.retryTimer !== null) {
            clearTimeout(this.retryTimer);
            this.retryTimer = null;
        }
    }
    dispose() {
        this.disposed = true;
        this.clearTimer();
        if (this.socket) {
            try {
                this.socket.close();
            }
            catch {
                // Ignore
            }
            this.socket = null;
        }
    }
}
