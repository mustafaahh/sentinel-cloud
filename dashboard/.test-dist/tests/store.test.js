import assert from 'node:assert/strict';
import test from 'node:test';
import { createWsReconnectDelay, INITIAL_SENTINEL_STATE, sentinelReducer, SentinelWsClient, } from '../src/store/sentinelStore.js';
import { SAMPLE_METRICS, SAMPLE_NODES, SAMPLE_OVERVIEW, SAMPLE_SLA, } from '../src/lib/sampleData.js';
test('sentinelReducer handles HYDRATE_LIVE, WS updates, and ENTER_SIMULATION', () => {
    let state = sentinelReducer(INITIAL_SENTINEL_STATE, {
        type: 'HYDRATE_LIVE',
        payload: {
            nodes: [
                { name: 'api-2', role: 'api', zone: 'zone-b', state: 'healthy', last_latency_ms: 9, consecutive_failures: 0 },
                { name: 'api-1', role: 'api', zone: 'zone-a', state: 'healthy', last_latency_ms: 8, consecutive_failures: 0 },
            ],
            events: [
                { id: 'e1', ts: '2026-01-01T00:00:01Z', type: 'node_recovered', severity: 'info', node: 'api-1', message: 'ok' },
            ],
            metrics: SAMPLE_METRICS,
            metricsHistory: [SAMPLE_METRICS],
            sla: SAMPLE_SLA,
            overview: SAMPLE_OVERVIEW,
        },
    });
    assert.equal(state.connectionMode, 'live');
    assert.deepEqual(state.nodes.map((n) => n.name), ['api-1', 'api-2']);
    assert.equal(state.events.length, 1);
    state = sentinelReducer(state, {
        type: 'WS_EVENT',
        event: { id: 'e2', ts: '2026-01-01T00:00:02Z', type: 'chaos_started', severity: 'warning', node: 'api-2', message: 'delay' },
    });
    assert.equal(state.events[0].id, 'e2');
    assert.equal(state.events.length, 2);
    state = sentinelReducer(state, {
        type: 'WS_NODE',
        node: { name: 'api-2', role: 'api', zone: 'zone-b', state: 'suspect', last_latency_ms: 210, consecutive_failures: 2 },
    });
    assert.equal(state.nodes.find((n) => n.name === 'api-2')?.state, 'suspect');
    state = sentinelReducer(state, {
        type: 'WS_NODE',
        node: { name: 'api-2', role: 'api', zone: 'zone-b', state: 'removed', last_latency_ms: 0, consecutive_failures: 0 },
    });
    assert.equal(state.nodes.some((n) => n.name === 'api-2'), false);
    state = sentinelReducer(state, { type: 'ENTER_SIMULATION', error: 'unreachable' });
    assert.equal(state.connectionMode, 'simulation');
    assert.equal(state.wsConnected, false);
    assert.equal(state.nodes.length, SAMPLE_NODES.length);
    assert.equal(state.error, 'unreachable');
    state = sentinelReducer(state, { type: 'RESET_STORE' });
    assert.equal(state.connectionMode, 'connecting');
    assert.equal(state.nodes.length, 0);
});
test('SentinelWsClient streams snapshot/events/nodes and handles reconnect & unauthorized', () => {
    const actions = [];
    const sockets = [];
    let unauthorizedCount = 0;
    let exhaustedCount = 0;
    assert.equal(createWsReconnectDelay(0), 1000);
    assert.equal(createWsReconnectDelay(2), 4000);
    assert.equal(createWsReconnectDelay(10), 10000);
    const client = new SentinelWsClient({
        url: 'ws://localhost:9000/ws?token=abc',
        maxRetriesBeforeSimulation: 1,
        createSocket: () => {
            const ws = {
                onopen: null,
                onmessage: null,
                onerror: null,
                onclose: null,
                close: () => { },
            };
            sockets.push(ws);
            return ws;
        },
        onAction: (a) => actions.push(a),
        onUnauthorized: () => {
            unauthorizedCount += 1;
        },
        onReconnectExhausted: () => {
            exhaustedCount += 1;
        },
    });
    client.connect();
    assert.equal(sockets.length, 1);
    sockets[0].onopen?.({});
    sockets[0].onmessage?.({
        data: JSON.stringify({
            type: 'snapshot',
            payload: {
                nodes: [{ name: 'api-1', role: 'api', zone: 'zone-a', state: 'healthy', last_latency_ms: 4, consecutive_failures: 0 }],
                events: [{ id: 's1', ts: '2026-01-01T00:00:00Z', type: 'init', severity: 'info', node: null, message: 'boot' }],
            },
        }),
    });
    sockets[0].onmessage?.({
        data: JSON.stringify({
            type: 'event',
            payload: { id: 's2', ts: '2026-01-01T00:00:01Z', type: 'node_suspect', severity: 'warning', node: 'api-1', message: 'slow' },
        }),
    });
    assert.equal(actions.some((a) => a.type === 'WS_STATUS' && a.connected), true);
    assert.equal(actions.some((a) => a.type === 'WS_SNAPSHOT'), true);
    assert.equal(actions.some((a) => a.type === 'WS_EVENT'), true);
    sockets[0].onclose?.({ code: 1008 });
    assert.equal(unauthorizedCount, 1);
    assert.equal(exhaustedCount, 0);
    client.dispose();
});
