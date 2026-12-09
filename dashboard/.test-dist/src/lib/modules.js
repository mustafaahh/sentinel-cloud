export const MODULE_GROUPS = [
    'COMMAND',
    'INFRASTRUCTURE',
    'INTELLIGENCE',
    'SIMULATION LABS',
];
export const MODULES = [
    {
        id: 'control',
        num: '00',
        name: 'Control Center',
        group: 'COMMAND',
        kicker: 'SENTINEL / MODULE 00 · COMMAND',
        desc: 'Unified infrastructure command, cluster overview, and operational visibility.',
        icon: '◈',
        primaryActionLabel: 'Incident command',
    },
    {
        id: 'storage',
        num: '01',
        name: 'Storage Lab',
        group: 'INFRASTRUCTURE',
        kicker: 'SENTINEL / MODULE 01 · INFRASTRUCTURE',
        desc: 'Storage topology, quorum rules, anti-entropy sync, and consistency inspection.',
        icon: '▤',
        primaryActionLabel: 'Test write',
    },
    {
        id: 'filesystem',
        num: '02',
        name: 'File System',
        group: 'INFRASTRUCTURE',
        kicker: 'SENTINEL / MODULE 02 · INFRASTRUCTURE',
        desc: 'Distributed file namespace, chunk placement, integrity verification, and repair.',
        icon: '▱',
        primaryActionLabel: 'Upload file',
    },
    {
        id: 'jobs',
        num: '03',
        name: 'Batch Jobs',
        group: 'INFRASTRUCTURE',
        kicker: 'SENTINEL / MODULE 03 · INFRASTRUCTURE',
        desc: 'MapReduce job queues, execution timelines, locality metrics, and worker health.',
        icon: '⌘',
        primaryActionLabel: 'Submit job',
    },
    {
        id: 'scheduler',
        num: '04',
        name: 'Scheduler Lab',
        group: 'INFRASTRUCTURE',
        kicker: 'SENTINEL / MODULE 04 · INFRASTRUCTURE',
        desc: 'Workload orchestration, scheduling simulations, and zone-aware placement.',
        icon: '◷',
        primaryActionLabel: 'Run simulation',
    },
    {
        id: 'tenants',
        num: '05',
        name: 'SLA & Tenants',
        group: 'INFRASTRUCTURE',
        kicker: 'SENTINEL / MODULE 05 · INFRASTRUCTURE',
        desc: 'SLO burn rates, error budgets, tenant quotas, and incident reports.',
        icon: '⌂',
        primaryActionLabel: 'SLA report',
    },
    {
        id: 'security',
        num: '06',
        name: 'Security',
        group: 'INTELLIGENCE',
        kicker: 'SENTINEL / MODULE 06 · INTELLIGENCE',
        desc: 'Rate limits, login lockouts, blocked attack telemetry, and RBAC posture.',
        icon: '⬡',
        primaryActionLabel: 'Inspect alerts',
    },
    {
        id: 'insights',
        num: '07',
        name: 'Insights',
        group: 'INTELLIGENCE',
        kicker: 'SENTINEL / MODULE 07 · INTELLIGENCE',
        desc: 'Cross-platform telemetry explorer, anomalies, and cache efficiency insights.',
        icon: '⌁',
        primaryActionLabel: 'Ask Sentinel',
    },
    {
        id: 'deploy',
        num: '08',
        name: 'One-Click Deploy',
        group: 'INTELLIGENCE',
        kicker: 'SENTINEL / MODULE 08 · INTELLIGENCE',
        desc: 'Self-healing static and container website hosting with public gateway links.',
        icon: '⇧',
        primaryActionLabel: 'Deploy app',
    },
    {
        id: 'vote',
        num: '09',
        name: 'Live Vote',
        group: 'SIMULATION LABS',
        kicker: 'SENTINEL / MODULE 09 · SIMULATION LABS',
        desc: 'Zero-loss quorum voting, retry integrity tracking, and live poll counts.',
        icon: '◉',
        primaryActionLabel: 'Check integrity',
    },
    {
        id: 'arena',
        num: '10',
        name: 'Attack Arena',
        group: 'SIMULATION LABS',
        kicker: 'SENTINEL / MODULE 10 · SIMULATION LABS',
        desc: 'Audience cyber defense arena, fairness throttling, and real-user canary p95.',
        icon: '⌬',
        primaryActionLabel: 'View leaderboard',
    },
    {
        id: 'scaling',
        num: '11',
        name: 'Predictive Scaling',
        group: 'SIMULATION LABS',
        kicker: 'SENTINEL / MODULE 11 · SIMULATION LABS',
        desc: 'Traffic load forecasting, reactive vs predictive scaling, and capacity headroom.',
        icon: '↗',
        primaryActionLabel: 'Forecast check',
    },
];
export const MODULE_MAP = Object.fromEntries(MODULES.map((m) => [m.id, m]));
export function parseHashRoute(hash) {
    const clean = hash.replace(/^#\/?/, '').trim().toLowerCase();
    if (!clean)
        return 'control';
    const match = MODULES.find((m) => m.id === clean || m.num === clean);
    return match ? match.id : 'control';
}
export function toHashRoute(id) {
    return `#/${id}`;
}
