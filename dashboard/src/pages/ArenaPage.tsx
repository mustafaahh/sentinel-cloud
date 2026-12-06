import React, { useCallback, useEffect, useRef, useState } from 'react';
import type { AuthSession, ModuleDef, SentinelState } from '../types/sentinel.js';
import type {
  ArenaLeaderboardResponse,
  ArenaPlayer,
  ArenaStatusResponse,
  PublicLanAddress,
} from '../types/p39.js';
import { ApiError } from '../lib/api.js';
import {
  deployHostedApp,
  fetchArenaLeaderboard,
  fetchArenaStatus,
  fetchHostedApps,
  fetchLanAddress,
  resetArena,
  simulateArenaScenario,
} from '../lib/p39Api.js';
import {
  SAMPLE_ARENA_LEADERBOARD,
  SAMPLE_ARENA_STATUS,
  SAMPLE_LAN_ADDRESS,
} from '../lib/p39SampleData.js';
import { canOperate } from '../lib/auth.js';
import {
  Badge,
  ModuleStat,
  PageHero,
  Panel,
  ProgressBar,
  QrCode,
  SidePanelStack,
} from '../components/ui/index.js';

export interface ArenaPageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

interface TerminalLine {
  id: string;
  tone: 'purple' | 'green' | 'red' | 'plain';
  text: string;
}

const SCENARIO_CARDS: Array<{
  id: 'flood' | 'bruteforce' | 'oversize' | 'injection';
  icon: string;
  title: string;
  severity: 'MEDIUM' | 'HIGH' | 'CRITICAL';
  tone: 'info' | 'warn' | 'bad';
  desc: string;
}> = [
  {
    id: 'flood',
    icon: '⌁',
    title: 'Flood burst',
    severity: 'HIGH',
    tone: 'warn',
    desc: 'Nginx limit_req (20 r/s, burst 40) + 50/s per-player fairness throttle',
  },
  {
    id: 'bruteforce',
    icon: '◈',
    title: 'Credential bruteforce',
    severity: 'MEDIUM',
    tone: 'info',
    desc: 'Login lockout guard · 5 failures trigger 60s HTTP 429 block',
  },
  {
    id: 'oversize',
    icon: '⛨',
    title: 'Oversize payload',
    severity: 'HIGH',
    tone: 'warn',
    desc: 'API 4 KB value & Gateway 64 KB body size enforcement (HTTP 413)',
  },
  {
    id: 'injection',
    icon: '▧',
    title: 'Key injection probe',
    severity: 'CRITICAL',
    tone: 'bad',
    desc: 'Strict key regex ^[a-zA-Z0-9_.-]{1,64}$ & tenant prefix isolation',
  },
];

const INITIAL_TERMINAL: TerminalLine[] = [
  { id: 't1', tone: 'purple', text: 'SENTINEL CYBER RANGE / READY' },
  { id: 't2', tone: 'plain', text: '[system] /arena/attack/* target envelope mounted' },
  { id: 't3', tone: 'green', text: '[safety] per-player fairness cap: 50 req/s enforced' },
  { id: 't4', tone: 'plain', text: '[canary] 500ms real-user probe watching p95 SLA' },
];

const EMPTY_LIVE_ARENA_STATUS: ArenaStatusResponse = {
  site_status: 'holding',
  total_attempts: 0,
  total_blocked: 0,
  blocked_pct: 0,
  real_user_p95_ms: 0,
  p95_target_ms: 250,
  availability_pct: 100,
  active_players: 0,
  total_players: 0,
  fairness_limit_per_s: 50,
  by_type: {
    flood: { attempts: 0, blocked: 0 },
    bruteforce: { attempts: 0, blocked: 0 },
    oversize: { attempts: 0, blocked: 0 },
    injection: { attempts: 0, blocked: 0 },
  },
};

const EMPTY_LIVE_ARENA_LEADERBOARD: ArenaLeaderboardResponse = {
  leaderboard: [],
  total_players: 0,
  site_status: 'holding',
};

export const ArenaPage: React.FC<ArenaPageProps> = ({
  moduleDef,
  session,
  state,
  onNotify,
  onUnauthorized,
}) => {
  const isSim = state.connectionMode === 'simulation';
  const canOp = canOperate(session);

  const [loading, setLoading] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [runningScenario, setRunningScenario] = useState<string | null>(null);
  const [status, setStatus] = useState<ArenaStatusResponse>(() =>
    isSim ? SAMPLE_ARENA_STATUS : EMPTY_LIVE_ARENA_STATUS
  );
  const [leaderboard, setLeaderboard] = useState<ArenaLeaderboardResponse>(() =>
    isSim ? SAMPLE_ARENA_LEADERBOARD : EMPTY_LIVE_ARENA_LEADERBOARD
  );
  const [lanInfo, setLanInfo] = useState<PublicLanAddress>(SAMPLE_LAN_ADDRESS);
  const [arenaHosted, setArenaHosted] = useState<boolean>(() => isSim);
  const [logs, setLogs] = useState<TerminalLine[]>(INITIAL_TERMINAL);

  const siteStatusRef = useRef<string>(status.site_status);
  siteStatusRef.current = status.site_status;
  const prevRankRef = useRef<Map<string, number>>(new Map());
  const [rankDeltas, setRankDeltas] = useState<Record<string, { delta: number; isNew: boolean }>>({});

  const applyLeaderboardWithDeltas = useCallback((lb: ArenaLeaderboardResponse) => {
    const prevMap = prevRankRef.current;
    const nextDeltas: Record<string, { delta: number; isNew: boolean }> = {};
    const nextMap = new Map<string, number>();

    for (const p of lb.leaderboard) {
      nextMap.set(p.player_id, p.rank);
      const oldRank = prevMap.get(p.player_id);
      if (prevMap.size > 0) {
        if (oldRank === undefined) {
          nextDeltas[p.player_id] = { delta: 0, isNew: true };
        } else if (oldRank !== p.rank) {
          nextDeltas[p.player_id] = { delta: oldRank - p.rank, isNew: false };
        }
      }
    }
    prevRankRef.current = nextMap;
    if (Object.keys(nextDeltas).length > 0) {
      setRankDeltas(nextDeltas);
    }
    setLeaderboard(lb);
  }, []);

  const loadAll = useCallback(
    async (showToast = false, quiet = false) => {
      if (isSim || !session.token) {
        setLoadError(null);
        setStatus(SAMPLE_ARENA_STATUS);
        applyLeaderboardWithDeltas(SAMPLE_ARENA_LEADERBOARD);
        setLanInfo(SAMPLE_LAN_ADDRESS);
        setArenaHosted(true);
        return;
      }
      if (!quiet) setLoading(true);
      try {
        const [stData, lbData, lanData, appsData] = await Promise.all([
          fetchArenaStatus(session.token),
          fetchArenaLeaderboard(session.token, 10),
          fetchLanAddress(),
          fetchHostedApps(session.token),
        ]);
        setLoadError(null);
        setStatus(stData);
        applyLeaderboardWithDeltas(lbData);
        setLanInfo(lanData);
        setArenaHosted(Array.isArray(appsData) && appsData.some((a) => a.name === 'arena'));
        if (showToast) {
          onNotify('Arena refreshed', `${lbData.total_players} players · site ${stData.site_status}.`, 'green');
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
        const msg = err instanceof Error ? err.message : 'Failed to fetch live Attack Arena telemetry';
        setLoadError(msg);
        if (showToast) {
          onNotify('Arena load failed', msg, 'red');
        }
      } finally {
        if (!quiet) setLoading(false);
      }
    },
    [isSim, session.token, applyLeaderboardWithDeltas, onNotify, onUnauthorized]
  );

  useEffect(() => {
    void loadAll(false);
    const timer = setInterval(() => void loadAll(false, true), 1800);
    return () => clearInterval(timer);
  }, [loadAll]);

  useEffect(() => {
    if (!state.arenaLeaderboard || isSim) return;
    const wsLb = state.arenaLeaderboard;
    if (Array.isArray(wsLb.leaderboard)) {
      applyLeaderboardWithDeltas({
        leaderboard: wsLb.leaderboard as unknown as ArenaPlayer[],
        total_players: Number(wsLb.total_players ?? wsLb.leaderboard.length),
        site_status: String(wsLb.site_status ?? siteStatusRef.current),
      });
    }
  }, [state.arenaLeaderboard, isSim, applyLeaderboardWithDeltas]);

  const appendLogs = (entries: Array<{ tone: TerminalLine['tone']; text: string }>) => {
    const stamped = entries.map((e, i) => ({
      id: `${Date.now()}-${i}-${Math.random().toString(36).slice(2, 6)}`,
      tone: e.tone,
      text: e.text,
    }));
    setLogs((prev) => [...prev.slice(-18), ...stamped]);
  };

  const handleLaunchScenario = async (scenarioId: string) => {
    if (!canOp || runningScenario) return;
    setRunningScenario(scenarioId);
    appendLogs([{ tone: 'purple', text: `[operator] launching scenario: ${scenarioId}` }]);

    try {
      if (isSim || !session.token) {
        await new Promise((r) => setTimeout(r, 300));
        const simPlayerId = 'plr_sim_range';
        setStatus((prev) => ({
          ...prev,
          total_attempts: prev.total_attempts + 12,
          total_blocked: prev.total_blocked + 12,
          blocked_pct: 97.2,
          real_user_p95_ms: Number((prev.real_user_p95_ms + 6.5).toFixed(1)),
        }));
        applyLeaderboardWithDeltas({
          ...leaderboard,
          leaderboard: [
            {
              player_id: simPlayerId,
              handle: `range-${scenarioId}`,
              score: 32,
              attempts: 12,
              blocked: 12,
              impact: 0,
              pressure_seconds: 0,
              fairness_rejected: 0,
              joined_at: Date.now() / 1000,
              rank: 1,
            },
            ...leaderboard.leaderboard
              .filter((p) => p.player_id !== simPlayerId)
              .map((p, idx) => ({ ...p, rank: idx + 2 })),
          ].slice(0, 10),
          total_players: Math.max(leaderboard.total_players, 4),
        });
        appendLogs([
          { tone: 'red', text: `[attack] 12 ${scenarioId} probes dispatched -> Gateway /arena/attack/*` },
          { tone: 'green', text: `[defence] 12/12 blocked · canary p95 holding under 250 ms` },
        ]);
        onNotify('Scenario executed (simulated)', `${scenarioId} blocked 12/12 probes.`, 'green');
        return;
      }

      const res = await simulateArenaScenario(session.token, { scenario: scenarioId, count: 12 });
      setStatus(res.status);
      applyLeaderboardWithDeltas(res.leaderboard);
      appendLogs([
        ...(res.logs || []).map((line) => ({
          tone: (line.includes('BLOCKED') ? 'green' : line.includes('error') ? 'red' : 'plain') as TerminalLine['tone'],
          text: line,
        })),
        {
          tone: 'purple',
          text: `[summary] ${res.scenario}: ${res.blocked} blocked / ${res.allowed} allowed · site ${res.status.site_status}`,
        },
      ]);
      onNotify('Scenario completed', `${res.scenario}: ${res.blocked}/${res.count} requests blocked.`, 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      appendLogs([{ tone: 'red', text: `[error] ${err instanceof Error ? err.message : 'Simulation failed'}` }]);
      onNotify('Scenario failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setRunningScenario(null);
    }
  };

  const handleResetArena = async () => {
    if (!canOp) return;
    try {
      if (isSim || !session.token) {
        prevRankRef.current = new Map();
        setRankDeltas({});
        setLeaderboard({ leaderboard: [], total_players: 0, site_status: 'holding' });
        setStatus({ ...SAMPLE_ARENA_STATUS, total_attempts: 0, total_blocked: 0, blocked_pct: 0, active_players: 0, total_players: 0 });
        appendLogs([{ tone: 'purple', text: '[system] arena reset (simulated)' }]);
        return;
      }
      await resetArena(session.token);
      prevRankRef.current = new Map();
      setRankDeltas({});
      appendLogs([{ tone: 'purple', text: '[system] arena players, scores, and canary reset' }]);
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Reset failed', err instanceof Error ? err.message : 'Error', 'red');
    }
  };

  const handleDeployArenaApp = async () => {
    if (!canOp || isSim || !session.token) return;
    setRunningScenario('deploy-arena');
    try {
      await deployHostedApp(session.token, { name: 'arena', replicas: 2, autoscale: false, sample: 'arena' });
      setArenaHosted(true);
      onNotify('Mobile Arena deployed', `Live at ${lanInfo.arena_url}`, 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Deploy failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setRunningScenario(null);
    }
  };

  const copyArenaUrl = async () => {
    try {
      await navigator.clipboard.writeText(lanInfo.arena_url);
      onNotify('Copied arena link', lanInfo.arena_url, 'green');
    } catch {
      onNotify('Arena link', lanInfo.arena_url, 'violet');
    }
  };

  const targetMs = Math.max(50, status.p95_target_ms || 250);
  const p95Ms = Number(status.real_user_p95_ms || 0);
  const meterPct = Math.min(100, Math.round((p95Ms / (targetMs * 1.5)) * 100));
  const targetMarkerPct = Math.round((targetMs / (targetMs * 1.5)) * 100);
  const isPressure = status.site_status === 'under pressure' || p95Ms > targetMs;

  return (
    <div>
      <PageHero
        eyebrow={moduleDef.kicker}
        title="Attack Arena"
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        onRefresh={() => void loadAll(true)}
        refreshing={loading}
        primaryLabel="Run all scenarios"
        primaryHidden={!canOp}
        onPrimaryAction={() => void handleLaunchScenario('all')}
        badgeText={isSim ? 'SIMULATED' : undefined}
      />

      {loadError && !isSim && (
        <div className="zero-loss-banner bad" role="alert" style={{ marginBottom: 14 }}>
          <strong>⚠ Unable to load live Attack Arena data</strong>
          <span>{loadError}</span>
        </div>
      )}

      <div className="kpi-trio">
        <ModuleStat
          label="Blocked attacks"
          value={`${Number(status.blocked_pct || 0).toFixed(1)}%`}
          detail={`${status.total_blocked} / ${status.total_attempts} requests defended`}
        />
        <ModuleStat
          label="Real-user canary p95"
          value={`${p95Ms.toFixed(1)} ms`}
          detail={`SLA target ${targetMs} ms · avail ${Number(status.availability_pct || 100).toFixed(1)}%`}
        />
        <ModuleStat
          label="Arena participants"
          value={leaderboard.total_players}
          detail={`${status.active_players} active · site ${status.site_status.toUpperCase()}`}
        />
      </div>

      <Panel
        title="Real-user p95 vs target meter"
        subtitle="500ms background canary probe measuring real-user latency impact during attacks"
        headerRight={<Badge tone={isPressure ? 'warn' : 'ok'}>{status.site_status.toUpperCase()}</Badge>}
      >
        <div className="p95-meter-wrap">
          <div className="p95-meter-head">
            <span className="small muted">Observed p95: <strong className="mono">{p95Ms.toFixed(1)} ms</strong></span>
            <span className="small muted">Target threshold: <strong className="mono">{targetMs} ms</strong></span>
          </div>
          <div className="p95-meter-track">
            <div
              className={`p95-meter-fill ${isPressure ? 'pressure' : 'holding'}`}
              style={{ width: `${Math.max(4, meterPct)}%` }}
            />
            <div className="p95-target-marker" style={{ left: `${targetMarkerPct}%` }} title={`Target ${targetMs} ms`} />
          </div>
          <div className="chart-labels">
            <span>0 ms (Ideal)</span>
            <span>Target {targetMs} ms</span>
            <span>{Math.round(targetMs * 1.5)} ms+ (Pressure)</span>
          </div>
        </div>
      </Panel>

      <div className="module-section-title">
        <h3>Cyber range · scenario library</h3>
        <span>ISOLATED GATEWAY DEFENCE SCENARIOS</span>
      </div>

      <div className="arena-layout">
        <div className="workspace-main">
          <div className="scenario-grid">
            {SCENARIO_CARDS.map((sc) => (
              <article key={sc.id} className="scenario-card">
                <div className="scenario-icon">{sc.icon}</div>
                <div className="health-row">
                  <h4>{sc.title}</h4>
                  <Badge tone={sc.tone}>{sc.severity}</Badge>
                </div>
                <p>{sc.desc}</p>
                <button
                  type="button"
                  className="secondary-btn"
                  disabled={!canOp || runningScenario !== null}
                  onClick={() => void handleLaunchScenario(sc.id)}
                >
                  {runningScenario === sc.id ? 'Running...' : 'Load scenario →'}
                </button>
              </article>
            ))}
          </div>

          <Panel
            title="Live Leaderboard"
            subtitle="Animated rank shifts · 1 pt/blocked + 10 bonus pts/s when p95 > target"
            headerRight={
              canOp ? (
                <button type="button" className="secondary-btn" onClick={() => void handleResetArena()}>
                  Reset arena
                </button>
              ) : null
            }
          >
            {leaderboard.leaderboard.length === 0 ? (
              <div className="empty-note">No arena players yet. Launch a scenario above or scan the mobile QR code to join.</div>
            ) : (
              <div className="arena-lb-list">
                {leaderboard.leaderboard.map((player) => {
                  const shift = rankDeltas[player.player_id];
                  const movedUp = shift && shift.delta > 0;
                  const movedDown = shift && shift.delta < 0;
                  const isNew = shift && shift.isNew;
                  return (
                    <div
                      key={player.player_id}
                      className={`arena-lb-row ${movedUp ? 'rank-up' : movedDown ? 'rank-down' : isNew ? 'rank-new' : ''}`}
                    >
                      <div className="arena-lb-left">
                        <span className="arena-rank mono">#{player.rank}</span>
                        {movedUp && <span className="rank-chip up">▲ +{shift.delta}</span>}
                        {movedDown && <span className="rank-chip down">▼ {shift.delta}</span>}
                        {isNew && <span className="rank-chip new">NEW</span>}
                        <div style={{ minWidth: 0 }}>
                          <div className="arena-handle">{player.handle}</div>
                          <div className="small muted mono">
                            {player.blocked}/{player.attempts} blocked · impact {player.impact}
                          </div>
                        </div>
                      </div>
                      <div className="arena-score mono">{player.score} pts</div>
                    </div>
                  );
                })}
              </div>
            )}
          </Panel>

          <Panel
            title="Audience mobile join · QR & link"
            subtitle="Let participants join from phones on LAN and stress Sentinel defences together"
            badge={arenaHosted ? 'HOSTED' : 'NOT DEPLOYED'}
          >
            <div className="qr-share-row">
              <QrCode value={lanInfo.arena_url} size={120} label="Scan to join Attack Arena" />
              <div className="qr-share-info">
                <div className="eyebrow" style={{ marginBottom: 4 }}>MOBILE ARENA URL ({lanInfo.source.toUpperCase()})</div>
                <a href={lanInfo.arena_url} target="_blank" rel="noreferrer" className="app-public-link mono">
                  {lanInfo.arena_url}
                </a>
                <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', marginTop: 10 }}>
                  <button type="button" className="secondary-btn" onClick={() => void copyArenaUrl()}>
                    Copy link
                  </button>
                  <a href={lanInfo.arena_url} target="_blank" rel="noreferrer" className="secondary-btn" style={{ textDecoration: 'none' }}>
                    Open page ↗
                  </a>
                  {!arenaHosted && canOp && (
                    <button
                      type="button"
                      className="primary-btn"
                      disabled={runningScenario !== null}
                      onClick={() => void handleDeployArenaApp()}
                    >
                      Deploy arena app
                    </button>
                  )}
                </div>
              </div>
            </div>
          </Panel>
        </div>

        <SidePanelStack>
          <Panel title="Range safety envelope" subtitle="Strict local containment" headerRight={<Badge tone="ok">ISOLATED</Badge>}>
            <div style={{ display: 'grid', gap: 8 }}>
              <div className="health-row">
                <span className="small">External routing</span>
                <Badge tone="ok">Blocked</Badge>
              </div>
              <div className="health-row">
                <span className="small">Target scope</span>
                <b className="small mono">/arena/attack/*</b>
              </div>
              <div className="health-row">
                <span className="small">Fairness limit</span>
                <b className="small mono">{status.fairness_limit_per_s}/s per player</b>
              </div>
              <div className="health-row">
                <span className="small">Canary interval</span>
                <b className="small mono">500 ms</b>
              </div>
            </div>
            <div className="divider" />
            <div className="small muted mono" style={{ marginBottom: 6 }}>BLOCKED BY VECTOR</div>
            <div style={{ display: 'grid', gap: 6 }}>
              {Object.entries(status.by_type || {}).map(([vec, st]) => (
                <ProgressBar
                  key={vec}
                  label={vec}
                  value={st.attempts > 0 ? (st.blocked / st.attempts) * 100 : 0}
                  valueText={`${st.blocked}/${st.attempts}`}
                  tone="green"
                />
              ))}
            </div>
          </Panel>

          <div className="arena-terminal" id="arenaTerminal" aria-label="Range terminal output">
            {logs.map((line) => (
              <div key={line.id} className={line.tone === 'plain' ? undefined : line.tone}>
                {line.text}
              </div>
            ))}
          </div>
        </SidePanelStack>
      </div>
    </div>
  );
};
