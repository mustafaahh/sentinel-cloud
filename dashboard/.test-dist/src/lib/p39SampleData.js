export const SAMPLE_LAN_ADDRESS = {
    ip: 'localhost',
    gateway_port: 8080,
    gateway_url: 'http://localhost:8080',
    vote_url: 'http://localhost:8080/apps/vote/',
    arena_url: 'http://localhost:8080/apps/arena/',
    status_url: 'http://localhost:3000/status',
    source: 'fallback',
};
export const SAMPLE_APP_SAMPLES = [
    { name: 'hello', title: 'Hello Sentinel', desc: 'Multi-zone static landing card', available: 'true' },
    { name: 'portfolio', title: 'Developer Portfolio', desc: 'Responsive project showcase', available: 'true' },
    { name: 'countdown', title: 'Launch Countdown', desc: 'Real-time release countdown timer', available: 'true' },
    { name: 'vote', title: 'Live Vote App', desc: 'Zero-loss quorum mobile voting UI', available: 'true' },
    { name: 'arena', title: 'Attack Arena App', desc: 'Mobile cyber defense arena UI', available: 'true' },
];
export const SAMPLE_HOSTED_APPS = [
    {
        name: 'hello',
        replicas: 3,
        desired_replicas: 3,
        healthy_replicas: 3,
        source: 'zip',
        image: 'sentinel-app-hello',
        created_at: new Date(Date.now() - 420_000).toISOString(),
        autoscale: true,
        version: 2,
        sample: 'hello',
        url: 'http://localhost:8080/apps/hello/',
        host_url: 'http://hello.localhost:8080',
        path_url: 'http://localhost:8080/apps/hello/',
        containers: [
            { name: 'app-hello-1', zone: 'zone-a', state: 'healthy', last_latency_ms: 2.1 },
            { name: 'app-hello-2', zone: 'zone-b', state: 'healthy', last_latency_ms: 2.4 },
            { name: 'app-hello-3', zone: 'zone-c', state: 'healthy', last_latency_ms: 2.2 },
        ],
    },
    {
        name: 'vote',
        replicas: 2,
        desired_replicas: 2,
        healthy_replicas: 2,
        source: 'zip',
        image: 'sentinel-app-vote',
        created_at: new Date(Date.now() - 210_000).toISOString(),
        autoscale: false,
        version: 1,
        sample: 'vote',
        url: 'http://localhost:8080/apps/vote/',
        host_url: 'http://vote.localhost:8080',
        path_url: 'http://localhost:8080/apps/vote/',
        containers: [
            { name: 'app-vote-1', zone: 'zone-a', state: 'healthy', last_latency_ms: 2.8 },
            { name: 'app-vote-2', zone: 'zone-b', state: 'healthy', last_latency_ms: 3.1 },
        ],
    },
];
export const SAMPLE_APP_RELEASES = [
    {
        id: 'rel-sim-2',
        app_name: 'hello',
        version: 2,
        action: 'scale',
        source: 'sample',
        image: 'sentinel-app-hello',
        replicas: 3,
        status: 'success',
        timestamp: new Date(Date.now() - 180_000).toISOString(),
        ts_epoch: Date.now() / 1000 - 180,
        sample: 'hello',
        note: 'Scaled 2 -> 3 replicas',
    },
    {
        id: 'rel-sim-1',
        app_name: 'hello',
        version: 1,
        action: 'deploy',
        source: 'sample',
        image: 'sentinel-app-hello',
        replicas: 2,
        status: 'success',
        timestamp: new Date(Date.now() - 420_000).toISOString(),
        ts_epoch: Date.now() / 1000 - 420,
        sample: 'hello',
        note: 'Initial deploy (hello)',
    },
    {
        id: 'rel-sim-3',
        app_name: 'vote',
        version: 1,
        action: 'deploy',
        source: 'sample',
        image: 'sentinel-app-vote',
        replicas: 2,
        status: 'success',
        timestamp: new Date(Date.now() - 210_000).toISOString(),
        ts_epoch: Date.now() / 1000 - 210,
        sample: 'vote',
        note: 'Initial deploy (vote)',
    },
];
export const SAMPLE_VOTE_RESULTS = {
    poll: 'demo',
    question: 'Which cloud capability matters most?',
    options: ['Self-healing', 'Zero-loss storage', 'Auto-scaling', 'DDoS defence'],
    counts: {
        'Self-healing': 16,
        'Zero-loss storage': 24,
        'Auto-scaling': 7,
        'DDoS defence': 5,
    },
    total: 52,
    acks: 3,
    nodes_answered: ['storage-1', 'storage-2', 'storage-3'],
    quorum_met: true,
    served_by: 'api-1',
    bots_enabled: false,
    bots_cast: 0,
    active_batches: 0,
    storage_config: { n: 3, w: 2, r: 2, mode: 'strong' },
    partition: { active: false, groups: [] },
    replicas: [
        { node: 'storage-1', label: 'Replica A', zone: 'zone-a', state: 'healthy', reachable: true, latency_ms: 4.2, key_count: 52, writes: 104 },
        { node: 'storage-2', label: 'Replica B', zone: 'zone-b', state: 'healthy', reachable: true, latency_ms: 4.8, key_count: 52, writes: 104 },
        { node: 'storage-3', label: 'Replica C', zone: 'zone-c', state: 'healthy', reachable: true, latency_ms: 5.1, key_count: 52, writes: 104 },
    ],
};
export const SAMPLE_VOTE_INTEGRITY = {
    poll: 'demo',
    intended: 52,
    stored: 52,
    lost: 0,
    duplicates_rejected: 3,
    pending: 0,
    storage_nodes_answered: 3,
};
export const SAMPLE_ARENA_STATUS = {
    site_status: 'holding',
    total_attempts: 48,
    total_blocked: 46,
    blocked_pct: 95.8,
    real_user_p95_ms: 18.4,
    p95_target_ms: 250,
    availability_pct: 100.0,
    active_players: 2,
    total_players: 3,
    fairness_limit_per_s: 50,
    by_type: {
        flood: { attempts: 18, blocked: 17 },
        bruteforce: { attempts: 10, blocked: 10 },
        oversize: { attempts: 10, blocked: 10 },
        injection: { attempts: 10, blocked: 9 },
    },
};
export const SAMPLE_ARENA_LEADERBOARD = {
    leaderboard: [
        { player_id: 'plr_sim1', handle: 'cyber-fox', score: 24, attempts: 25, blocked: 24, impact: 0, pressure_seconds: 0, fairness_rejected: 0, joined_at: Date.now() / 1000 - 120, rank: 1 },
        { player_id: 'plr_sim2', handle: 'red-lynx', score: 15, attempts: 15, blocked: 15, impact: 0, pressure_seconds: 0, fairness_rejected: 0, joined_at: Date.now() / 1000 - 90, rank: 2 },
        { player_id: 'plr_sim3', handle: 'null-hawk', score: 7, attempts: 8, blocked: 7, impact: 0, pressure_seconds: 0, fairness_rejected: 0, joined_at: Date.now() / 1000 - 60, rank: 3 },
    ],
    total_players: 3,
    site_status: 'holding',
};
export const SAMPLE_AUTOSCALE_CONFIG = {
    scale_up_cpu: 75,
    scale_down_cpu: 35,
    up_window_s: 5,
    down_window_s: 30,
    cooldown_s: 20,
    mode: 'predictive',
    min_replicas: 2,
    max_replicas: 8,
    horizon_s: 15,
    slope_window_s: 10,
    desired_replicas: 3,
    current_replicas: 3,
    placement: 'spread',
};
export const SAMPLE_FORECAST_POINTS = Array.from({ length: 24 }, (_, idx) => {
    const ts = Math.floor(Date.now() / 1000) - (23 - idx) * 2;
    const rps = Number((34 + Math.sin(idx * 0.42) * 14 + idx * 2.1).toFixed(2));
    const cpu = Number((38 + Math.sin(idx * 0.4) * 10 + idx * 1.4).toFixed(2));
    const forecastRps = Number((rps + 12 + idx * 0.4).toFixed(2));
    const predictedCpu = Number((cpu + 9 + idx * 0.35).toFixed(2));
    return {
        timestamp: ts,
        time_iso: new Date(ts * 1000).toISOString(),
        rps,
        cpu,
        ema_rps: Number((rps * 0.94).toFixed(2)),
        slope_rps: 1.4,
        forecast_rps: forecastRps,
        predicted_cpu: predictedCpu,
        lower_rps: Math.max(0, Number((forecastRps - 9).toFixed(2))),
        upper_rps: Number((forecastRps + 9).toFixed(2)),
        lower_cpu: Math.max(0, Number((predictedCpu - 6.5).toFixed(2))),
        upper_cpu: Number((predictedCpu + 6.5).toFixed(2)),
        actual_rps: rps,
        actual_cpu: cpu,
        lower: Math.max(0, Number((predictedCpu - 6.5).toFixed(2))),
        upper: Number((predictedCpu + 6.5).toFixed(2)),
        horizon_s: 15,
    };
});
export function buildSimulatedCapacity(addVcpu, addMemGb, costTol, baselineCpu = 78) {
    const factor = 1 + (addVcpu / 12) * 0.65 + (addMemGb / 48) * 0.15;
    const projected = Number(Math.max(18, Math.min(100, baselineCpu / factor)).toFixed(1));
    const headroom = Number(Math.max(0, 100 - projected).toFixed(1));
    const costDelta = Number((addVcpu * 0.65 + addMemGb * 0.05).toFixed(1));
    const within = costDelta <= costTol;
    const recReplicas = Math.min(8, Math.max(2, 3 + Math.round(addVcpu / 16)));
    return {
        additional_vcpu: addVcpu,
        additional_memory_gb: addMemGb,
        cost_tolerance_pct: costTol,
        baseline_cpu_pct: Number(baselineCpu.toFixed(1)),
        projected_peak_cpu_pct: projected,
        headroom_pct: headroom,
        estimated_cost_delta_pct: costDelta,
        within_cost_tolerance: within,
        recommended_replicas: recReplicas,
        recommended_mode: projected >= 70 ? 'predictive' : 'reactive',
        recommendations: [
            { pool: 'API Compute Pool', action: `Scale to ${recReplicas} replicas (+${addVcpu} vCPU)`, priority: baselineCpu > 70 ? 'High priority' : 'Optimal' },
            { pool: 'Autoscaler Policy', action: `Run ${projected >= 70 ? 'predictive' : 'reactive'} mode (15s horizon)`, priority: 'Recommended' },
            { pool: 'Budget Guardrail', action: `Est. +${costDelta}% vs ${costTol}% tolerance`, priority: within ? 'Within budget' : 'Over tolerance' },
        ],
    };
}
