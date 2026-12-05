import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type {
  AuthSession,
  CheckerReport,
  ModuleDef,
  PartitionState,
  SentinelState,
  StorageConfig,
  StorageKeyDetailResponse,
  StorageKeysListResponse,
  StorageOverviewResponse,
  StorageTestOpResponse,
} from '../types/sentinel.js';
import {
  ApiError,
  fetchCheckerReport,
  fetchPartitionState,
  fetchStorageConfig,
  fetchStorageKeyDetail,
  fetchStorageKeys,
  fetchStorageOverview,
  resetChecker,
  testReadStorage,
  testWriteStorage,
  triggerChaosAction,
  updateStorageConfig,
} from '../lib/api.js';
import { canAdmin, canOperate } from '../lib/auth.js';
import {
  SAMPLE_CHECKER_REPORT,
  SAMPLE_PARTITION,
  SAMPLE_STORAGE_CONFIG,
  SAMPLE_STORAGE_KEYS,
  SAMPLE_STORAGE_KEY_DETAIL,
  SAMPLE_STORAGE_OVERVIEW,
} from '../lib/sampleData.js';
import {
  Badge,
  DonutGauge,
  ModuleStat,
  PageHero,
  Panel,
  ProgressBar,
  SidePanelStack,
} from '../components/ui/index.js';

export interface StorageLabPageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

const SOFT_KEY_CAPACITY = 500; // Simulated pool gauge scale when SQLite has no fixed disk quota

export const StorageLabPage: React.FC<StorageLabPageProps> = ({
  moduleDef,
  session,
  state,
  onNotify,
  onUnauthorized,
}) => {
  const isSim = state.connectionMode === 'simulation';
  const canOp = canOperate(session);
  const isAdmin = canAdmin(session);

  const [loading, setLoading] = useState(false);
  const [hasLiveData, setHasLiveData] = useState(false);
  const [storageOv, setStorageOv] = useState<StorageOverviewResponse>(() =>
    isSim ? SAMPLE_STORAGE_OVERVIEW : { nodes: {}, healthy_nodes: 0, total_nodes: 0, total_keys: 0, total_writes: 0, total_syncs: 0, replication_health_pct: 0 }
  );
  const [config, setConfig] = useState<StorageConfig>(() =>
    isSim ? SAMPLE_STORAGE_CONFIG : { n: 3, w: 2, r: 2, mode: 'strong' }
  );
  const [partition, setPartition] = useState<PartitionState>(() =>
    isSim ? SAMPLE_PARTITION : { active: false, groups: [], seconds_remaining: 0 }
  );
  const [keysList, setKeysList] = useState<StorageKeysListResponse>(() =>
    isSim ? SAMPLE_STORAGE_KEYS : { keys: [], count: 0 }
  );
  const [selectedKey, setSelectedKey] = useState<string>(isSim ? 'gold:demo' : '');
  const [keyDetail, setKeyDetail] = useState<StorageKeyDetailResponse>(() =>
    isSim ? SAMPLE_STORAGE_KEY_DETAIL : { key: '—', nodes: {}, in_sync: true }
  );
  const [checker, setChecker] = useState<CheckerReport>(() =>
    isSim
      ? SAMPLE_CHECKER_REPORT
      : { total_ops: 0, puts: 0, gets: 0, failed_ops: 0, stale_reads: 0, lost_writes: 0, conflicts: 0, problems: [] }
  );

  const [writeKey, setWriteKey] = useState('demo');
  const [writeVal, setWriteVal] = useState('v1');
  const [writeResult, setWriteResult] = useState<{ status: number; data: StorageTestOpResponse } | null>(null);

  const [readKey, setReadKey] = useState('demo');
  const [readResult, setReadResult] = useState<{ status: number; data: StorageTestOpResponse } | null>(null);

  const [keyFilter, setKeyFilter] = useState('');
  const [opReport, setOpReport] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const writeInputRef = useRef<HTMLInputElement | null>(null);
  const selectedKeyRef = useRef<string>(selectedKey);
  selectedKeyRef.current = selectedKey;

  const loadKeyDetail = useCallback(
    async (keyToInspect: string) => {
      if (isSim || !session.token || !keyToInspect.trim()) return;
      try {
        const detail = await fetchStorageKeyDetail(session.token, keyToInspect);
        setKeyDetail(detail);
      } catch {
        // Keep previous detail on transient error
      }
    },
    [isSim, session.token]
  );

  const loadAll = useCallback(
    async (showToast = false, quiet = false) => {
      if (isSim || !session.token) {
        setStorageOv(SAMPLE_STORAGE_OVERVIEW);
        setConfig(SAMPLE_STORAGE_CONFIG);
        setPartition(SAMPLE_PARTITION);
        setKeysList(SAMPLE_STORAGE_KEYS);
        setKeyDetail(SAMPLE_STORAGE_KEY_DETAIL);
        setChecker(SAMPLE_CHECKER_REPORT);
        return;
      }
      if (!quiet) setLoading(true);
      try {
        const [ovRes, cfgRes, partRes, keysRes, chkRes] = await Promise.all([
          fetchStorageOverview(session.token),
          fetchStorageConfig(session.token),
          fetchPartitionState(session.token),
          fetchStorageKeys(session.token),
          fetchCheckerReport(session.token),
        ]);
        setStorageOv(ovRes);
        setConfig(cfgRes);
        setPartition(partRes);
        setKeysList(keysRes);
        setChecker(chkRes);
        setHasLiveData(true);

        const curSel = selectedKeyRef.current;
        const targetKey =
          curSel && keysRes.keys.some((k) => k.key === curSel)
            ? curSel
            : keysRes.keys[0]?.key || curSel;
        if (targetKey) {
          setSelectedKey(targetKey);
          const det = await fetchStorageKeyDetail(session.token, targetKey);
          setKeyDetail(det);
        }
        if (showToast) {
          onNotify('Storage refreshed', 'Replica telemetry and consistency state updated.', 'green');
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) {
          onUnauthorized();
          return;
        }
        if (showToast) {
          onNotify('Storage refresh failed', err instanceof Error ? err.message : 'Unable to reach controller', 'red');
        }
      } finally {
        if (!quiet) setLoading(false);
      }
    },
    [isSim, session.token, onNotify, onUnauthorized]
  );

  useEffect(() => {
    void loadAll(false);
    if (isSim || !session.token) return undefined;
    const timer = setInterval(() => {
      void loadAll(false, true);
    }, 4000);
    return () => clearInterval(timer);
  }, [loadAll, isSim, session.token]);

  const nodeEntries = useMemo(() => Object.values(storageOv.nodes ?? {}), [storageOv.nodes]);
  const healthyCount =
    storageOv.healthy_nodes ?? nodeEntries.filter((n) => n.state === 'healthy').length;
  const totalCount = storageOv.total_nodes ?? nodeEntries.length;
  const maxKeys =
    storageOv.total_keys ??
    Math.max(0, ...nodeEntries.map((n) => Number(n.key_count ?? 0)));
  const totalWrites =
    storageOv.total_writes ??
    nodeEntries.reduce((acc, n) => acc + Number(n.stats?.writes ?? 0), 0);
  const totalSyncs =
    storageOv.total_syncs ??
    nodeEntries.reduce((acc, n) => acc + Number(n.stats?.syncs ?? 0), 0);
  const repHealthPct =
    storageOv.replication_health_pct ??
    (totalCount > 0 ? Number(((healthyCount / totalCount) * 100).toFixed(1)) : 0);
  const utilizationPct = Math.min(
    100,
    Math.round((maxKeys / Math.max(1, SOFT_KEY_CAPACITY)) * 1000) / 10
  );

  const nTotal = config.n || 3;
  const rwSum = config.r + config.w;
  const strictOverlap = rwSum > nTotal;

  const handleSaveQuorum = async (next: Partial<StorageConfig>) => {
    const merged = { ...config, ...next };
    setConfig(merged);
    if (!isAdmin || isSim || !session.token) return;
    try {
      const saved = await updateStorageConfig(session.token, next);
      setConfig({
        n: saved.n ?? merged.n,
        w: saved.w ?? merged.w,
        r: saved.r ?? merged.r,
        mode: saved.mode ?? merged.mode,
      });
      onNotify(
        'Quorum updated',
        `N=${merged.n}, W=${merged.w}, R=${merged.r}, mode=${String(merged.mode).toUpperCase()}`,
        'green'
      );
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Config update failed', err instanceof Error ? err.message : 'Admin required', 'red');
    }
  };

  const handlePartition = async () => {
    if (!canOp || isSim || !session.token) return;
    setBusy(true);
    try {
      await triggerChaosAction(session.token, 'partition_storage', {
        groups: [['storage-1', 'storage-2'], ['storage-3']],
        duration_s: 60,
      });
      onNotify('Partition injected', 'Split [storage-1, storage-2] | [storage-3] for 60s.', 'amber');
      await loadAll(false);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Partition failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusy(false);
    }
  };

  const handleHeal = async () => {
    if (!canOp || isSim || !session.token) return;
    setBusy(true);
    try {
      await triggerChaosAction(session.token, 'heal_partition', {});
      onNotify('Partition healed', 'All 3 storage nodes can communicate again.', 'green');
      await loadAll(false);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Heal failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusy(false);
    }
  };

  const handleTestWrite = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!canOp || !writeKey.trim()) return;
    if (isSim || !session.token) {
      onNotify('Simulation mode', 'Test writes require a live controller connection.', 'amber');
      return;
    }
    setBusy(true);
    try {
      const res = await testWriteStorage(session.token, writeKey.trim(), writeVal);
      setWriteResult(res);
      const storageKey = res.data.storage_key || (writeKey.includes(':') ? writeKey.trim() : `gold:${writeKey.trim()}`);
      setSelectedKey(storageKey);
      setReadKey(writeKey.trim());
      await loadAll(false);
      await loadKeyDetail(storageKey);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Test write failed', err instanceof Error ? err.message : 'Write error', 'red');
    } finally {
      setBusy(false);
    }
  };

  const handleTestRead = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!readKey.trim()) return;
    if (isSim || !session.token) {
      onNotify('Simulation mode', 'Test reads require a live controller connection.', 'amber');
      return;
    }
    setBusy(true);
    try {
      const res = await testReadStorage(session.token, readKey.trim());
      setReadResult(res);
      const storageKey = res.data.storage_key || (readKey.includes(':') ? readKey.trim() : `gold:${readKey.trim()}`);
      setSelectedKey(storageKey);
      const [det, chk] = await Promise.all([
        fetchStorageKeyDetail(session.token, storageKey),
        fetchCheckerReport(session.token),
      ]);
      setKeyDetail(det);
      setChecker(chk);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Test read failed', err instanceof Error ? err.message : 'Read error', 'red');
    } finally {
      setBusy(false);
    }
  };

  const handleResetChecker = async () => {
    if (!canOp || isSim || !session.token) return;
    setBusy(true);
    try {
      await resetChecker(session.token);
      const chk = await fetchCheckerReport(session.token);
      setChecker(chk);
      onNotify('Checker reset', 'Cleared consistency operation history.', 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Reset failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusy(false);
    }
  };

  const runStorageOperation = (kind: 'analyze' | 'rebalance' | 'report') => {
    if (kind === 'analyze') {
      setOpReport(
        `Live growth snapshot: ${maxKeys} unique keys across ${healthyCount}/${totalCount} healthy replicas, ${totalWrites} total writes, and ${checker.total_ops} checked ops. (SIMULATED projection: +15% key growth at current rate.)`
      );
    } else if (kind === 'rebalance') {
      setOpReport(
        `Anti-entropy status: ${totalSyncs} background sync cycles completed across peers. ${
          partition.active
            ? 'Partition active — sync paused across split boundary until healed.'
            : 'All reachable peers are converging automatically.'
        }`
      );
      void loadAll(false);
    } else {
      setOpReport(
        `Capacity report: Quorum N=${config.n}, W=${config.w}, R=${config.r} (${String(
          config.mode
        ).toUpperCase()}), stale reads=${checker.stale_reads}, lost writes=${checker.lost_writes}, conflicts=${checker.conflicts}.`
      );
    }
  };

  const filteredKeys = useMemo(() => {
    const q = keyFilter.trim().toLowerCase();
    return keysList.keys.filter((item) => !q || item.key.toLowerCase().includes(q));
  }, [keysList.keys, keyFilter]);

  const replicaNames = ['storage-1', 'storage-2', 'storage-3'];
  const partitionedSet = useMemo(() => {
    if (!partition.active || !partition.groups || partition.groups.length < 2) return new Set<string>();
    const sorted = [...partition.groups].sort((a, b) => a.length - b.length);
    return new Set(sorted[0] ?? []);
  }, [partition]);

  return (
    <div>
      <PageHero
        eyebrow="SENTINEL / MODULE 01 · INFRASTRUCTURE"
        title="Intelligent Storage Command Center"
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        onRefresh={() => void loadAll(true)}
        refreshing={loading}
        primaryLabel="Test write"
        primaryHidden={!canOp}
        onPrimaryAction={() => {
          writeInputRef.current?.focus();
          writeInputRef.current?.scrollIntoView({ behavior: 'smooth', block: 'center' });
        }}
        badgeText={isSim ? 'SIMULATED' : undefined}
      />

      {/* KPI Trio */}
      <div className="kpi-trio">
        <ModuleStat
          label="Storage used"
          value={!isSim && !hasLiveData ? '—' : `${maxKeys} keys`}
          detail={!isSim && !hasLiveData ? 'Loading live storage metrics...' : `${totalWrites} SQLite writes · ${totalSyncs} syncs`}
        />
        <ModuleStat
          label="Utilization"
          value={!isSim && !hasLiveData ? '—' : `${utilizationPct.toFixed(1)}%`}
          detail={`vs ${SOFT_KEY_CAPACITY}-key lab scale (SIMULATED quota)`}
        />
        <ModuleStat
          label="Replication health"
          value={!isSim && !hasLiveData ? '—' : `${repHealthPct.toFixed(1)}%`}
          detail={!isSim && !hasLiveData ? 'Querying replicas...' : `${healthyCount}/${totalCount} storage nodes healthy`}
        />
      </div>

      {/* Main Column + Vertical Side Stack */}
      <div className="storage-layout" style={{ marginTop: 14 }}>
        <Panel
          title="Capacity architecture"
          subtitle={`REPLICATED SQLITE TIER · ${healthyCount}/${totalCount} NODES`}
          badge={isSim ? 'SIMULATED' : `${totalCount} REPLICAS`}
        >
          <div className="storage-visual">
            <DonutGauge
              value={utilizationPct}
              label="LAB SCALE"
              valueText={`${utilizationPct.toFixed(0)}%`}
              size={146}
            />
            <div>
              <div className="big-number">
                {maxKeys}{' '}
                <span className="muted" style={{ fontSize: 15 }}>
                  keys
                </span>
              </div>
              <p className="muted" style={{ fontSize: 10, margin: '6px 0 12px' }}>
                Per-node SQLite key distribution across the 3-way quorum cluster (quota scale is SIMULATED).
              </p>
              <div className="pool-list">
                {nodeEntries.map((st) => {
                  const pct = Math.min(100, Math.round((st.key_count / Math.max(1, maxKeys || 1)) * 100));
                  return (
                    <ProgressBar
                      key={st.node}
                      label={`${st.node} (${st.state})`}
                      value={pct}
                      valueText={`${st.key_count} keys`}
                      meta={`writes: ${st.stats?.writes ?? 0} · pulled: ${st.stats?.keys_pulled ?? 0} · pushed: ${st.stats?.keys_pushed ?? 0}`}
                      tone={st.state === 'healthy' ? 'violet' : 'red'}
                    />
                  );
                })}
              </div>
            </div>
          </div>
        </Panel>

        <SidePanelStack>
          <Panel
            title="Replication health"
            badge={
              <Badge tone={healthyCount === totalCount ? 'ok' : healthyCount >= 2 ? 'warn' : 'bad'}>
                {repHealthPct.toFixed(0)}%
              </Badge>
            }
          >
            <div className="event-list">
              {nodeEntries.map((st) => (
                <div className="finding" key={st.node}>
                  <span
                    className="event-dot"
                    style={{ background: st.state === 'healthy' ? 'var(--green)' : 'var(--red)' }}
                  />
                  <div>
                    <strong>{st.node}</strong>
                    <small>
                      {st.key_count} keys · {st.stats?.syncs ?? 0} anti-entropy syncs
                    </small>
                  </div>
                  <Badge tone={st.state === 'healthy' ? 'ok' : 'bad'}>{st.state}</Badge>
                </div>
              ))}
            </div>
          </Panel>

          <Panel title="Storage operations" badge="LIVE ANALYSIS">
            <p className="muted small" style={{ marginTop: 0 }}>
              Inspect live replication balance and consistency health across SQLite peers.
            </p>
            <div className="module-actions" style={{ marginTop: 10 }}>
              <button type="button" className="secondary-btn" onClick={() => runStorageOperation('analyze')}>
                Analyze growth
              </button>
              <button type="button" className="secondary-btn" onClick={() => runStorageOperation('rebalance')}>
                Rebalance
              </button>
              <button type="button" className="secondary-btn" onClick={() => runStorageOperation('report')}>
                Capacity report
              </button>
            </div>
            {opReport && (
              <div className="op-note" style={{ marginTop: 12 }}>
                {opReport}
              </div>
            )}
          </Panel>
        </SidePanelStack>
      </div>

      {/* Consistency Lab */}
      <div className="module-section-title">
        <h3>Consistency &amp; Quorum Lab</h3>
        <span>
          N={nTotal} · W={config.w} · R={config.r} · {String(config.mode).toUpperCase()}
        </span>
      </div>

      <Panel
        title="Quorum & Partition Controls"
        subtitle={`LIVE RULE: R + W > ${nTotal} GUARANTEES QUORUM OVERLAP`}
        headerRight={
          <Badge tone={partition.active ? 'bad' : strictOverlap ? 'ok' : 'warn'}>
            {partition.active
              ? `PARTITIONED (${Math.round(partition.seconds_remaining ?? 0)}s)`
              : strictOverlap
                ? `R + W = ${rwSum} > ${nTotal}`
                : `R + W = ${rwSum} ≤ ${nTotal}`}
          </Badge>
        }
      >
        <div className="quorum-controls-grid">
          <div className="scale-control" style={{ border: 0, padding: 0 }}>
            <label>
              <span>Write quorum (W)</span>
              <b className="mono">{config.w}</b>
            </label>
            <input
              type="range"
              min={1}
              max={3}
              step={1}
              value={config.w}
              disabled={!isAdmin}
              aria-label="Write quorum W"
              onChange={(e) => void handleSaveQuorum({ w: Number(e.target.value) })}
            />
          </div>

          <div className="scale-control" style={{ border: 0, padding: 0 }}>
            <label>
              <span>Read quorum (R)</span>
              <b className="mono">{config.r}</b>
            </label>
            <input
              type="range"
              min={1}
              max={3}
              step={1}
              value={config.r}
              disabled={!isAdmin}
              aria-label="Read quorum R"
              onChange={(e) => void handleSaveQuorum({ r: Number(e.target.value) })}
            />
          </div>

          <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
            <span className="small muted">Consistency mode</span>
            <div className="pill-tabs" role="group" aria-label="Consistency mode switch">
              <button
                type="button"
                className={config.mode === 'strong' ? 'active' : ''}
                disabled={!isAdmin}
                onClick={() => void handleSaveQuorum({ mode: 'strong' })}
              >
                Strong (CP)
              </button>
              <button
                type="button"
                className={config.mode === 'relaxed' ? 'active' : ''}
                disabled={!isAdmin}
                onClick={() => void handleSaveQuorum({ mode: 'relaxed' })}
              >
                Relaxed (AP)
              </button>
            </div>
            {!isAdmin && (
              <span className="small muted">Admin role required to edit W/R/mode.</span>
            )}
          </div>

          <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
            <span className="small muted">Network partition</span>
            <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
              <button
                type="button"
                className="secondary-btn"
                disabled={!canOp || busy || isSim}
                onClick={() => void handlePartition()}
              >
                Partition [1,2] | [3]
              </button>
              <button
                type="button"
                className="secondary-btn"
                disabled={!canOp || busy || isSim}
                onClick={() => void handleHeal()}
              >
                Heal partition
              </button>
            </div>
          </div>
        </div>
      </Panel>

      {/* Three Replica Cards for Chosen Key */}
      <div className="module-section-title">
        <h3>Replica Inspector · {keyDetail.key}</h3>
        <span>
          <Badge tone={keyDetail.in_sync ? 'ok' : 'warn'}>
            {keyDetail.in_sync ? 'ALL REPLICAS IN SYNC' : 'DIVERGED / MISSING'}
          </Badge>
        </span>
      </div>
      <div className="replica-cards">
        {replicaNames.map((rName) => {
          const rec = keyDetail.nodes?.[rName];
          const isolated = partitionedSet.has(rName);
          return (
            <div className={`panel replica-card ${isolated ? 'isolated' : ''}`} key={rName}>
              <div className="panel-head">
                <div className="panel-title">{rName}</div>
                <Badge tone={isolated ? 'info' : rec?.exists ? 'ok' : 'warn'}>
                  {isolated ? 'PARTITIONED' : rec?.exists ? 'STORED' : 'MISSING'}
                </Badge>
              </div>
              <div className="panel-body">
                <div className="small muted">Value</div>
                <div className="mono" style={{ fontSize: 13, fontWeight: 700, margin: '3px 0 8px', wordBreak: 'break-word' }}>
                  {rec?.exists ? String(rec.value ?? '') : '—'}
                </div>
                <div className="small muted">Version vector</div>
                <div className="mono small" style={{ marginTop: 2, wordBreak: 'break-word' }}>
                  {rec?.version ? JSON.stringify(rec.version) : '—'}
                </div>
              </div>
            </div>
          );
        })}
      </div>

      {/* Write & Read Test Boxes */}
      <div className="two-col-grid" style={{ marginTop: 14 }}>
        <Panel title="Write test (PUT /kv)" subtitle="USES ACTIVE W QUORUM">
          <form onSubmit={handleTestWrite} style={{ display: 'grid', gap: 10 }}>
            <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 8 }}>
              <input
                ref={writeInputRef}
                className="field"
                value={writeKey}
                onChange={(e) => setWriteKey(e.target.value)}
                placeholder="Key (e.g. demo)"
                aria-label="Test write key"
              />
              <input
                className="field"
                value={writeVal}
                onChange={(e) => setWriteVal(e.target.value)}
                placeholder="Value"
                aria-label="Test write value"
              />
            </div>
            <button
              type="submit"
              className="primary-btn"
              disabled={!canOp || busy || isSim}
            >
              Execute test write
            </button>
          </form>
          {writeResult && (
            <div className="op-note" style={{ marginTop: 12 }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8, marginBottom: 4 }}>
                <strong className="mono">HTTP {writeResult.status}</strong>
                <div style={{ display: 'flex', gap: 6 }}>
                  <Badge tone={writeResult.data.quorum_met ? 'ok' : 'bad'}>
                    {writeResult.data.quorum_met ? 'QUORUM MET' : 'QUORUM NOT MET'}
                  </Badge>
                  {writeResult.data.stale !== undefined && (
                    <Badge tone={writeResult.data.stale ? 'warn' : 'ok'}>
                      {writeResult.data.stale ? 'STALE / HINTED' : 'FRESH'}
                    </Badge>
                  )}
                </div>
              </div>
              <div className="mono small">
                nodes_answered: {(writeResult.data.nodes_answered ?? []).join(', ') || 'none'}
                {writeResult.data.served_by ? ` · served_by: ${writeResult.data.served_by}` : ''}
              </div>
              {writeResult.data.detail && (
                <div className="small bad" style={{ marginTop: 4 }}>{writeResult.data.detail}</div>
              )}
            </div>
          )}
        </Panel>

        <Panel title="Read test (GET /kv)" subtitle="USES ACTIVE R QUORUM & READ REPAIR">
          <form onSubmit={handleTestRead} style={{ display: 'grid', gap: 10 }}>
            <input
              className="field"
              value={readKey}
              onChange={(e) => setReadKey(e.target.value)}
              placeholder="Key (e.g. demo)"
              aria-label="Test read key"
            />
            <button
              type="submit"
              className="secondary-btn"
              disabled={busy || isSim}
            >
              Execute test read
            </button>
          </form>
          {readResult && (
            <div className="op-note" style={{ marginTop: 12 }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8, marginBottom: 4 }}>
                <strong className="mono">
                  HTTP {readResult.status}
                  {readResult.data.value !== undefined ? ` · "${readResult.data.value}"` : ''}
                </strong>
                <div style={{ display: 'flex', gap: 6 }}>
                  <Badge tone={readResult.data.stale ? 'warn' : 'ok'}>
                    stale: {String(Boolean(readResult.data.stale))}
                  </Badge>
                  {readResult.data.x_cache && (
                    <span className="tag">X-Cache: {readResult.data.x_cache}</span>
                  )}
                </div>
              </div>
              <div className="mono small">
                nodes_answered: {(readResult.data.nodes_answered ?? []).join(', ') || 'none'}
                {readResult.data.served_by ? ` · served_by: ${readResult.data.served_by}` : ''}
              </div>
              {readResult.data.detail && (
                <div className="small bad" style={{ marginTop: 4 }}>{readResult.data.detail}</div>
              )}
            </div>
          )}
        </Panel>
      </div>

      {/* Consistency Checker & Key Browser */}
      <div className="two-col-grid" style={{ marginTop: 14 }}>
        <Panel
          title="Consistency checker"
          subtitle={`${checker.total_ops} RECORDED OPS (${checker.puts} PUTS · ${checker.gets} GETS)`}
          headerRight={
            canOp && (
              <button
                type="button"
                className="secondary-btn"
                style={{ padding: '5px 9px', fontSize: 9 }}
                disabled={busy || isSim}
                onClick={() => void handleResetChecker()}
              >
                Reset checker
              </button>
            )
          }
        >
          <div className="metric-strip" style={{ marginBottom: 12 }}>
            <div className="mini-metric">
              <span>Stale reads</span>
              <strong className={checker.stale_reads > 0 ? 'warn' : ''}>{checker.stale_reads}</strong>
              <small>cached stale: {checker.cached_stale_reads ?? 0}</small>
            </div>
            <div className="mini-metric">
              <span>Lost writes</span>
              <strong className={checker.lost_writes > 0 ? 'bad' : ''}>{checker.lost_writes}</strong>
              <small>failed ops: {checker.failed_ops}</small>
            </div>
            <div className="mini-metric">
              <span>Conflicts</span>
              <strong className={checker.conflicts > 0 ? 'warn' : ''}>{checker.conflicts}</strong>
              <small>concurrent versions</small>
            </div>
          </div>

          {checker.problems.length === 0 ? (
            <div className="small muted">No linearizability violations or lost writes detected.</div>
          ) : (
            <div className="problem-list">
              {checker.problems.slice(0, 12).map((p, idx) => (
                <div className="problem-item mono small" key={idx}>
                  {p}
                </div>
              ))}
            </div>
          )}
        </Panel>

        <Panel
          title="Key browser"
          subtitle={`${keysList.count} KEYS ACROSS STORAGE NODES`}
          headerRight={
            <input
              className="field"
              style={{ width: 150, padding: '6px 9px', fontSize: 10 }}
              placeholder="Filter keys..."
              value={keyFilter}
              onChange={(e) => setKeyFilter(e.target.value)}
            />
          }
        >
          {filteredKeys.length === 0 ? (
            <div className="empty-note">No keys match filter.</div>
          ) : (
            <div className="key-browser-list">
              {filteredKeys.slice(0, 40).map((item) => {
                const active = item.key === selectedKey;
                const shortName = item.key.startsWith('gold:') ? item.key.slice(5) : item.key;
                return (
                  <button
                    key={item.key}
                    type="button"
                    className={`key-row-btn ${active ? 'active' : ''}`}
                    onClick={() => {
                      setSelectedKey(item.key);
                      setWriteKey(shortName);
                      setReadKey(shortName);
                      void loadKeyDetail(item.key);
                    }}
                  >
                    <span className="mono" style={{ fontSize: 10, fontWeight: 600 }}>
                      {item.key}
                    </span>
                    <span className="tag">{item.nodes.length}/3 nodes</span>
                  </button>
                );
              })}
            </div>
          )}
        </Panel>
      </div>
    </div>
  );
};
