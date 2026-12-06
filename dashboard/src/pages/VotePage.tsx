import React, { useCallback, useEffect, useState } from 'react';
import type { AuthSession, ModuleDef, SentinelState } from '../types/sentinel.js';
import type { PublicLanAddress, VoteIntegrityReport, VoteLabResults } from '../types/p39.js';
import { ApiError } from '../lib/api.js';
import {
  breakVoteStorage,
  castVoteBatch,
  deployHostedApp,
  fetchHostedApps,
  fetchLanAddress,
  fetchVoteIntegrity,
  fetchVoteResults,
  resetVoteIntegrity,
  restoreVoteStorage,
  setVoteBots,
} from '../lib/p39Api.js';
import {
  SAMPLE_LAN_ADDRESS,
  SAMPLE_VOTE_INTEGRITY,
  SAMPLE_VOTE_RESULTS,
} from '../lib/p39SampleData.js';
import { canOperate } from '../lib/auth.js';
import { triggerTextDownload } from '../lib/download.js';
import {
  Badge,
  ModuleStat,
  PageHero,
  Panel,
  ProgressBar,
  QrCode,
  SidePanelStack,
} from '../components/ui/index.js';

export interface VotePageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

function replicaTone(state: string, reachable: boolean): 'ok' | 'warn' | 'bad' {
  if (!reachable && state === 'isolated') return 'warn';
  if (!reachable || state === 'failed') return 'bad';
  return 'ok';
}

const EMPTY_LIVE_VOTE_RESULTS: VoteLabResults = {
  poll: 'demo',
  question: 'Which cloud capability matters most?',
  options: ['Self-healing', 'Zero-loss storage', 'Auto-scaling', 'DDoS defence'],
  counts: {},
  total: 0,
  acks: 0,
  nodes_answered: [],
  quorum_met: true,
  served_by: 'gateway',
  bots_enabled: false,
  bots_cast: 0,
  active_batches: 0,
  storage_config: { n: 3, w: 2, r: 2, mode: 'strong' },
  partition: { active: false, groups: [] },
  replicas: [],
};

const EMPTY_LIVE_VOTE_INTEGRITY: VoteIntegrityReport = {
  poll: 'demo',
  intended: 0,
  stored: 0,
  lost: 0,
  duplicates_rejected: 0,
  pending: 0,
  storage_nodes_answered: 0,
};

export const VotePage: React.FC<VotePageProps> = ({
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
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [results, setResults] = useState<VoteLabResults>(() =>
    isSim ? SAMPLE_VOTE_RESULTS : EMPTY_LIVE_VOTE_RESULTS
  );
  const [integrity, setIntegrity] = useState<VoteIntegrityReport>(() =>
    isSim ? SAMPLE_VOTE_INTEGRITY : EMPTY_LIVE_VOTE_INTEGRITY
  );
  const [lanInfo, setLanInfo] = useState<PublicLanAddress>(SAMPLE_LAN_ADDRESS);
  const [voteAppHosted, setVoteAppHosted] = useState<boolean>(() => isSim);

  const loadAll = useCallback(
    async (showToast = false, quiet = false) => {
      if (isSim || !session.token) {
        setLoadError(null);
        setResults(SAMPLE_VOTE_RESULTS);
        setIntegrity(SAMPLE_VOTE_INTEGRITY);
        setLanInfo(SAMPLE_LAN_ADDRESS);
        setVoteAppHosted(true);
        return;
      }
      if (!quiet) setLoading(true);
      try {
        const [resData, intData, lanData, appsData] = await Promise.all([
          fetchVoteResults(session.token, 'demo'),
          fetchVoteIntegrity(session.token, 'demo'),
          fetchLanAddress(),
          fetchHostedApps(session.token),
        ]);
        setLoadError(null);
        setResults(resData);
        setIntegrity(intData);
        setLanInfo(lanData);
        setVoteAppHosted(Array.isArray(appsData) && appsData.some((a) => a.name === 'vote'));
        if (showToast) {
          onNotify('Vote Lab refreshed', `${resData.total} stored votes · ${intData.lost} lost.`, 'green');
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
        const msg = err instanceof Error ? err.message : 'Failed to fetch live voting data';
        setLoadError(msg);
        if (showToast) {
          onNotify('Vote refresh failed', msg, 'red');
        }
      } finally {
        if (!quiet) setLoading(false);
      }
    },
    [isSim, session.token, onNotify, onUnauthorized]
  );

  useEffect(() => {
    void loadAll(false);
    const timer = setInterval(() => void loadAll(false, true), 2000);
    return () => clearInterval(timer);
  }, [loadAll]);

  const handleCast50 = async () => {
    if (!canOp) return;
    setBusyAction('batch');
    try {
      if (isSim || !session.token) {
        setResults((prev) => ({ ...prev, total: prev.total + 50 }));
        setIntegrity((prev) => ({ ...prev, intended: prev.intended + 50, stored: prev.stored + 50, lost: 0, pending: 0 }));
        onNotify('Cast 50 votes (simulated)', '50 votes committed through simulated quorum.', 'green');
        return;
      }
      const res = await castVoteBatch(session.token, { poll: 'demo', count: 50, retry_window_s: 120 });
      onNotify('Batch started', `Casting ${res.count} votes (${res.batch_id}) with 120s retry window.`, 'green');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Batch failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const handleToggleBots = async () => {
    if (!canOp) return;
    setBusyAction('bots');
    const nextEnabled = !results.bots_enabled;
    try {
      if (isSim || !session.token) {
        setResults((prev) => ({ ...prev, bots_enabled: nextEnabled }));
        onNotify('Vote bots toggled', `Continuous bots ${nextEnabled ? 'ON' : 'OFF'} (simulated).`, 'violet');
        return;
      }
      await setVoteBots(session.token, { poll: 'demo', enabled: nextEnabled, rate_per_s: 4 });
      onNotify('Vote bots updated', `Continuous vote bots ${nextEnabled ? 'started' : 'stopped'}.`, 'green');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Bots toggle failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const handleBreakStorage = async () => {
    if (!canOp) return;
    setBusyAction('break');
    try {
      if (isSim || !session.token) {
        setResults((prev) => ({
          ...prev,
          quorum_met: false,
          acks: 1,
          partition: { active: true, groups: [['storage-1'], ['storage-2'], ['storage-3']], seconds_remaining: 15 },
          replicas: prev.replicas.map((r, i) => (i === 0 ? r : { ...r, state: 'isolated', reachable: false })),
        }));
        onNotify('Storage partitioned 15s (simulated)', 'Replicas B and C isolated; client retries remain pending.', 'amber');
        return;
      }
      await breakVoteStorage(session.token, 15);
      onNotify('Storage partitioned (15s)', 'Replicas B & C isolated. Votes retry until storage heals.', 'amber');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Break storage failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const handleRestore = async () => {
    if (!canOp) return;
    setBusyAction('restore');
    try {
      if (isSim || !session.token) {
        setResults(SAMPLE_VOTE_RESULTS);
        onNotify('Storage restored (simulated)', 'All 3 replicas reunited; quorum reached.', 'green');
        return;
      }
      await restoreVoteStorage(session.token);
      onNotify('Storage restored', 'Partition healed; pending votes flush automatically.', 'green');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Restore failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const handleResetIntegrity = async () => {
    if (!canOp) return;
    setBusyAction('reset');
    try {
      if (isSim || !session.token) {
        setIntegrity({ poll: 'demo', intended: 0, stored: 0, lost: 0, duplicates_rejected: 0, pending: 0, storage_nodes_answered: 3 });
        onNotify('Counters reset (simulated)', 'Vote integrity counters cleared.', 'violet');
        return;
      }
      await resetVoteIntegrity(session.token, 'demo');
      onNotify('Integrity counters reset', 'Cleared recorded intents and duplicate metrics.', 'green');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Reset failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const handleDeployVoteApp = async () => {
    if (!canOp || isSim || !session.token) return;
    setBusyAction('deploy-vote');
    try {
      await deployHostedApp(session.token, { name: 'vote', replicas: 2, autoscale: false, sample: 'vote' });
      setVoteAppHosted(true);
      onNotify('Mobile Vote app deployed', `Live at ${lanInfo.vote_url}`, 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Deploy failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const handleExport = () => {
    const payload = {
      exported_at: new Date().toISOString(),
      results,
      integrity,
    };
    triggerTextDownload('sentinel-vote-experiment.json', JSON.stringify(payload, null, 2), 'application/json;charset=utf-8');
    onNotify('Experiment exported', 'Downloaded JSON snapshot of poll counts, replicas, and integrity.', 'green');
  };

  const copyVoteLink = async () => {
    try {
      await navigator.clipboard.writeText(lanInfo.vote_url);
      onNotify('Copied mobile vote link', lanInfo.vote_url, 'green');
    } catch {
      onNotify('Mobile vote link', lanInfo.vote_url, 'violet');
    }
  };

  const replicas = results.replicas ?? [];
  const reachableCount = replicas.filter((r) => r.reachable).length;
  const quorumNeeded = results.storage_config?.w ?? 2;
  const consensusReached = replicas.length > 0 && reachableCount >= quorumNeeded && !results.partition?.active;
  const zeroLossProven = integrity.lost === 0 && integrity.pending === 0;
  const voteUrl = lanInfo.vote_url;

  return (
    <div>
      <PageHero
        eyebrow={moduleDef.kicker}
        title="Live Vote and Consensus Lab"
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        onRefresh={() => void loadAll(true)}
        refreshing={loading}
        primaryLabel="Check integrity"
        onPrimaryAction={() => void loadAll(true)}
        badgeText={isSim ? 'SIMULATED' : undefined}
      />

      {loadError && !isSim && (
        <div className="zero-loss-banner bad" role="alert" style={{ marginBottom: 14 }}>
          <strong>⚠ Unable to load live Vote Lab data</strong>
          <span>{loadError}</span>
        </div>
      )}

      <div className="kpi-trio">
        <ModuleStat
          label="Total stored votes"
          value={results.total}
          detail={`Poll: ${results.poll} · served by ${results.served_by || 'gateway'}`}
        />
        <ModuleStat
          label="Quorum chamber"
          value={`${reachableCount} / ${replicas.length}`}
          detail={`Need W=${quorumNeeded}, R=${results.storage_config?.r ?? 2} (${String(results.storage_config?.mode || 'strong').toUpperCase()})`}
        />
        <ModuleStat
          label="Zero-loss status"
          value={integrity.lost === 0 ? '0 lost' : `${integrity.lost} lost`}
          detail={`${integrity.stored}/${integrity.intended} stored · ${integrity.duplicates_rejected} dups blocked`}
        />
      </div>

      <div className="vote-layout">
        <div className="workspace-main">
          <Panel
            title="Consensus chamber"
            subtitle={`QUORUM W=${quorumNeeded} / R=${results.storage_config?.r ?? 2} · ${results.partition?.active ? 'PARTITION ACTIVE' : 'CLUSTER CONNECTED'}`}
            headerRight={<Badge tone={consensusReached ? 'ok' : 'warn'}>{consensusReached ? 'CONSENSUS REACHED' : 'QUORUM DEGRADED'}</Badge>}
          >
            <div className="vote-stage">
              <div className="vote-ring">
                {replicas.slice(0, 3).map((rep, idx) => {
                  const posClass = idx === 0 ? 'tri-a' : idx === 1 ? 'tri-b' : 'tri-c';
                  const letter = idx === 0 ? 'A' : idx === 1 ? 'B' : 'C';
                  const tone = replicaTone(rep.state, rep.reachable);
                  return (
                    <div
                      key={rep.node}
                      className={`vote-node ${posClass} tone-${tone}`}
                      title={`${rep.label} (${rep.node} · ${rep.zone}) — ${rep.state}`}
                    >
                      <span>{letter}</span>
                      <small>{rep.node.replace('storage-', 's')}</small>
                    </div>
                  );
                })}
                <div className={`vote-core ${consensusReached ? '' : 'degraded'}`}>
                  <div>
                    <strong>{reachableCount} / {replicas.length}</strong>
                    <small>{consensusReached ? 'QUORUM' : 'BLOCKED'}</small>
                  </div>
                </div>
              </div>
            </div>

            <div style={{ marginTop: 14 }}>
              <ProgressBar
                label={`Quorum threshold (${reachableCount} of ${replicas.length} storage replicas reachable)`}
                value={(reachableCount / Math.max(1, replicas.length)) * 100}
                valueText={consensusReached ? 'Quorum met' : `Need ${quorumNeeded}`}
                tone={consensusReached ? 'green' : 'amber'}
              />
            </div>

            <div style={{ marginTop: 16 }}>
              <div className="small muted mono" style={{ marginBottom: 8 }}>
                LIVE POLL COUNTS · {results.question.toUpperCase()}
              </div>
              <div style={{ display: 'grid', gap: 8 }}>
                {results.options.map((opt) => {
                  const count = Number(results.counts?.[opt] || 0);
                  const pct = results.total > 0 ? Math.round((count / results.total) * 100) : 0;
                  return (
                    <ProgressBar
                      key={opt}
                      label={opt}
                      value={pct}
                      valueText={`${count} (${pct}%)`}
                      tone="violet"
                    />
                  );
                })}
              </div>
            </div>
          </Panel>

          <Panel
            title="Integrity checker"
            subtitle="End-to-end zero-loss reconciliation (intended vs storage nodes)"
            headerRight={
              canOp ? (
                <button type="button" className="secondary-btn" disabled={busyAction !== null} onClick={() => void handleResetIntegrity()}>
                  Reset
                </button>
              ) : null
            }
          >
            <div className="integrity-banner-wrap">
              {zeroLossProven ? (
                <div className="zero-loss-banner ok">
                  <strong>✓ Zero loss proven</strong>
                  <span>
                    {integrity.intended > 0
                      ? `All ${integrity.intended} intended votes verified stored across storage quorum (0 lost, 0 pending).`
                      : '0 lost · 0 pending. Cast votes or break storage to test zero-loss recovery.'}
                  </span>
                </div>
              ) : (
                <div className={`zero-loss-banner ${integrity.lost > 0 ? 'bad' : 'warn'}`}>
                  <strong>{integrity.lost > 0 ? '⚠ Data loss detected' : '◌ Retrying pending votes'}</strong>
                  <span>
                    {integrity.pending} votes retrying in client backoff window · {integrity.lost} lost.
                  </span>
                </div>
              )}
            </div>

            <div className="integrity-metrics-grid">
              <div className="integrity-cell">
                <span>Sent (Intended)</span>
                <strong className="mono">{integrity.intended}</strong>
              </div>
              <div className="integrity-cell">
                <span>Stored</span>
                <strong className="mono ok">{integrity.stored}</strong>
              </div>
              <div className="integrity-cell">
                <span>Lost</span>
                <strong className={`mono ${integrity.lost > 0 ? 'bad' : 'ok'}`}>{integrity.lost}</strong>
              </div>
              <div className="integrity-cell">
                <span>Pending</span>
                <strong className={`mono ${integrity.pending > 0 ? 'warn' : ''}`}>{integrity.pending}</strong>
              </div>
            </div>
            <div className="small muted mono" style={{ marginTop: 10 }}>
              Duplicates rejected: {integrity.duplicates_rejected} · Storage nodes answered: {integrity.storage_nodes_answered ?? reachableCount}
            </div>
          </Panel>

          <Panel
            title="Public mobile vote · QR & link"
            subtitle="Audience phones retry automatically for 2 minutes through storage outages"
            badge={voteAppHosted ? 'HOSTED' : 'NOT DEPLOYED'}
          >
            <div className="qr-share-row">
              <QrCode value={voteUrl} size={130} label="Scan to open Mobile Vote" />
              <div className="qr-share-info">
                <div className="eyebrow" style={{ marginBottom: 4 }}>AUDIENCE VOTING URL ({lanInfo.source.toUpperCase()})</div>
                <a href={voteUrl} target="_blank" rel="noreferrer" className="app-public-link mono">
                  {voteUrl}
                </a>
                <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', marginTop: 10 }}>
                  <button type="button" className="secondary-btn" onClick={() => void copyVoteLink()}>
                    Copy link
                  </button>
                  <a href={voteUrl} target="_blank" rel="noreferrer" className="secondary-btn" style={{ textDecoration: 'none' }}>
                    Open page ↗
                  </a>
                  {!voteAppHosted && canOp && (
                    <button
                      type="button"
                      className="primary-btn"
                      disabled={busyAction !== null}
                      onClick={() => void handleDeployVoteApp()}
                    >
                      {busyAction === 'deploy-vote' ? 'Deploying...' : 'Deploy vote app'}
                    </button>
                  )}
                </div>
              </div>
            </div>
          </Panel>
        </div>

        <SidePanelStack>
          <Panel title="Replica responses" subtitle="3-node quorum storage state" badge={`${reachableCount}/${replicas.length} UP`}>
            {replicas.length === 0 ? (
              <div className="empty-note">Waiting for live storage replica status...</div>
            ) : (
              <div className="replica-list">
                {replicas.map((r) => (
                  <div key={r.node} className="replica-row">
                    <div>
                      <b style={{ fontSize: 12 }}>{r.label} ({r.node})</b>
                      <div className="muted mono" style={{ fontSize: 10 }}>
                        {r.zone} · {r.latency_ms.toFixed(1)} ms · {r.key_count} keys
                      </div>
                    </div>
                    <Badge tone={replicaTone(r.state, r.reachable)}>
                      {r.reachable ? 'YES' : r.state.toUpperCase()}
                    </Badge>
                  </div>
                ))}
              </div>
            )}
          </Panel>

          <Panel title="Experiment controls" subtitle="Drive traffic & inject quorum outage">
            <div className="side-actions-col">
              <button
                type="button"
                className="primary-btn"
                disabled={!canOp || busyAction !== null}
                onClick={() => void handleCast50()}
              >
                {busyAction === 'batch' ? 'Casting 50 votes...' : 'Cast 50 votes'}
              </button>
              <button
                type="button"
                className="secondary-btn"
                disabled={!canOp || busyAction !== null}
                onClick={() => void handleToggleBots()}
              >
                {results.bots_enabled
                  ? `Bots: ON (${results.bots_cast} sent) — Turn OFF`
                  : `Bots: OFF — Turn ON`}
              </button>
              <button
                type="button"
                className="secondary-btn"
                disabled={!canOp || busyAction !== null}
                onClick={() => void handleBreakStorage()}
              >
                {busyAction === 'break' ? 'Isolating...' : 'Break storage 15s'}
              </button>
              <button
                type="button"
                className="secondary-btn"
                disabled={!canOp || busyAction !== null}
                onClick={() => void handleRestore()}
              >
                {busyAction === 'restore' ? 'Restoring...' : 'Restore'}
              </button>
              <button type="button" className="secondary-btn" onClick={handleExport}>
                Export
              </button>
              {!canOp && (
                <div className="small muted">Sign in as operator or admin to run vote experiments.</div>
              )}
            </div>
          </Panel>
        </SidePanelStack>
      </div>
    </div>
  );
};
