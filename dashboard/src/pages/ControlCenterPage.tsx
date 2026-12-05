import React, { useEffect, useMemo, useState } from 'react';
import type {
  AuthSession,
  ModuleDef,
  NodeInfo,
  PartitionState,
  SentinelState,
} from '../types/sentinel.js';
import { fetchPartitionState } from '../lib/api.js';
import { canTriggerChaos } from '../lib/auth.js';
import { SAMPLE_CACHE_NODE, SAMPLE_PARTITION } from '../lib/sampleData.js';
import {
  AreaChart,
  Badge,
  EventList,
  KpiCard,
  LineChart,
  PageHero,
  Panel,
  ProgressBar,
  Skeleton,
} from '../components/ui/index.js';
import { TopologyCanvas } from '../components/control/TopologyCanvas.js';
import { NodeDetailDrawer } from '../components/control/NodeDetailDrawer.js';
import { GlobalOperationsModal } from '../components/control/GlobalOperationsModal.js';

export interface ControlCenterPageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  acknowledgedIds: string[];
  refreshing: boolean;
  onRefresh: () => void;
  onOpenIncidentCommand: () => void;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

type SortKey = 'cpu' | 'mem' | 'lat' | 'name' | 'state';

function healthBarTone(status: string): 'violet' | 'amber' | 'red' | 'green' {
  if (status === 'bad') return 'red';
  if (status === 'warn') return 'amber';
  return 'violet';
}

function nodeStateTone(state: string): 'ok' | 'warn' | 'bad' | 'info' {
  const s = state.toLowerCase();
  if (s === 'healthy') return 'ok';
  if (s === 'failed' || s === 'replacing') return 'bad';
  if (s === 'suspect' || s === 'starting' || s === 'draining') return 'warn';
  return 'info';
}

export const ControlCenterPage: React.FC<ControlCenterPageProps> = ({
  moduleDef,
  session,
  state,
  acknowledgedIds,
  refreshing,
  onRefresh,
  onOpenIncidentCommand,
  onNotify,
  onUnauthorized,
}) => {
  const isSim = state.connectionMode === 'simulation';
  const canIncident = canTriggerChaos(session);
  const ov = state.overview;

  const [partition, setPartition] = useState<PartitionState>(SAMPLE_PARTITION);
  const [selectedNode, setSelectedNode] = useState<NodeInfo | null>(null);
  const [globalMapOpen, setGlobalMapOpen] = useState(false);
  const [chartMetric, setChartMetric] = useState<'rps' | 'p95'>('rps');
  const [sortBy, setSortBy] = useState<SortKey>('cpu');
  const [sortAsc, setSortAsc] = useState(false);

  useEffect(() => {
    if (isSim || !session.token) {
      setPartition(SAMPLE_PARTITION);
      return undefined;
    }
    let cancelled = false;
    const loadPart = async () => {
      try {
        const res = await fetchPartitionState(session.token);
        if (!cancelled) setPartition(res);
      } catch {
        // Ignore transient poll errors
      }
    };
    void loadPart();
    const timer = setInterval(() => void loadPart(), 5000);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [isSim, session.token]);

  const allNodes = useMemo(() => {
    const base = [...state.nodes];
    const cacheNode = ov?.cache_node ?? (isSim ? SAMPLE_CACHE_NODE : null);
    if (cacheNode && !base.some((n) => n.name === cacheNode.name)) {
      base.push(cacheNode);
    }
    return base;
  }, [state.nodes, ov?.cache_node, isSim]);

  const liveSelectedNode = useMemo(() => {
    if (!selectedNode) return null;
    return allNodes.find((n) => n.name === selectedNode.name) ?? selectedNode;
  }, [allNodes, selectedNode]);

  const ackSet = useMemo(() => new Set(acknowledgedIds), [acknowledgedIds]);
  const openIncidents = useMemo(
    () => (ov?.open_incidents ?? []).filter((e) => !ackSet.has(e.id)),
    [ov?.open_incidents, ackSet]
  );
  const critCount = openIncidents.filter((e) => e.severity.toLowerCase() === 'critical').length;
  const warnCount = openIncidents.filter((e) => e.severity.toLowerCase() === 'warning').length;

  const busiestNodes = useMemo(() => {
    const dir = sortAsc ? 1 : -1;
    const copy = [...allNodes];
    copy.sort((a, b) => {
      if (sortBy === 'name') return a.name.localeCompare(b.name) * dir;
      if (sortBy === 'state') return a.state.localeCompare(b.state) * dir;
      if (sortBy === 'lat') return (a.last_latency_ms - b.last_latency_ms) * dir;
      if (sortBy === 'mem') return ((a.memory_pct ?? -1) - (b.memory_pct ?? -1)) * dir;
      const acpu = a.cpu_percent ?? a.last_latency_ms * 0.1;
      const bcpu = b.cpu_percent ?? b.last_latency_ms * 0.1;
      return (acpu - bcpu) * dir;
    });
    return copy.slice(0, 8);
  }, [allNodes, sortBy, sortAsc]);

  const toggleSort = (col: SortKey) => {
    if (sortBy === col) {
      setSortAsc((prev) => !prev);
    } else {
      setSortBy(col);
      setSortAsc(col === 'name');
    }
  };

  const historyPts = state.metricsHistory.slice(-120);
  const rpsValues = historyPts.map((p) => Number(p.rps ?? 0));
  const p95Values = historyPts.map((p) => Number(p.p95_ms ?? 0));
  const latestRps = state.metrics?.rps ?? (rpsValues[rpsValues.length - 1] ?? 0);
  const latestP95 = state.metrics?.p95_ms ?? (p95Values[p95Values.length - 1] ?? 0);

  return (
    <div>
      <PageHero
        eyebrow={moduleDef.kicker}
        title={moduleDef.name}
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        refreshLabel="↻ Refresh data"
        onRefresh={onRefresh}
        refreshing={refreshing}
        primaryLabel="⚑ Incident command"
        onPrimaryAction={onOpenIncidentCommand}
        primaryHidden={!canIncident}
        badgeText={isSim ? 'SIMULATED' : undefined}
      />

      {/* Four KPI Cards */}
      <div className="grid kpi-grid" aria-label="Cluster overview metrics">
        {ov ? (
          <>
            <KpiCard
              label="Managed nodes"
              value={ov.total_nodes}
              footnote={`${ov.healthy_nodes}/${ov.total_nodes} healthy across ${ov.zones.length} zones`}
              trend={ov.healthy_nodes === ov.total_nodes ? 'up' : 'down'}
            />
            <KpiCard
              label="Service availability"
              value={`${ov.availability_pct.toFixed(2)}%`}
              footnote={`SLA status: ${ov.sla_status.toUpperCase()}`}
              trend={ov.sla_status === 'ok' ? 'up' : 'down'}
            />
            <KpiCard
              label="Active workloads"
              value={ov.workloads.active}
              footnote={`${ov.workloads.apps_count} hosted apps · ${ov.workloads.batch_running} batch running`}
            />
            <KpiCard
              label="Open incidents"
              value={String(openIncidents.length).padStart(2, '0')}
              footnote={
                <span>
                  <span className="bad">{critCount} critical</span>
                  {' · '}
                  <span className="warn">{warnCount} warnings</span>
                </span>
              }
            />
          </>
        ) : (
          [0, 1, 2, 3].map((idx) => (
            <div key={idx} className="panel kpi">
              <Skeleton width="55%" height={11} />
              <div style={{ margin: '12px 0 8px' }}>
                <Skeleton width="42%" height={26} />
              </div>
              <Skeleton width="80%" height={10} />
            </div>
          ))
        )}
      </div>

      {/* Main Dashboard Grid: Topology + Right Vertical Stack */}
      <div className="grid dashboard-grid">
        <TopologyCanvas
          nodes={allNodes}
          partition={partition}
          isSimulation={isSim}
          onSelectNode={setSelectedNode}
        />

        <div className="right-stack">
          <Panel title="Infrastructure health" badge={isSim ? 'SIMULATED' : 'LIVE'}>
            <div className="health-list">
              {(ov?.health_bars ?? []).map((bar) => (
                <ProgressBar
                  key={bar.id}
                  label={bar.label}
                  value={bar.percent}
                  valueText={bar.value_label}
                  meta={bar.meta}
                  tone={healthBarTone(bar.status)}
                />
              ))}
              {(!ov || ov.health_bars.length === 0) && (
                <div className="small muted">Waiting for controller telemetry...</div>
              )}
            </div>
          </Panel>

          <Panel title="Zone status" badge={`${ov?.zones.length ?? 0} ZONES`}>
            <div className="health-list">
              {(ov?.zones ?? []).map((z) => (
                <div className="health-row" key={z.zone}>
                  <div>
                    <div className="health-name">{z.zone}</div>
                    <div className="health-meta">
                      {z.healthy}/{z.total} healthy · {z.status}
                    </div>
                  </div>
                  <span className={`status dot ${z.status === 'degraded' ? 'warn' : 'ok'}`}>
                    {z.avg_latency_ms.toFixed(0)} ms
                  </span>
                </div>
              ))}
            </div>
            <div className="divider" />
            <button
              type="button"
              className="secondary-btn"
              style={{ width: '100%' }}
              id="goGlobal"
              onClick={() => setGlobalMapOpen(true)}
            >
              Open global operations map →
            </button>
          </Panel>
        </div>
      </div>

      {/* Lower Grid: Throughput/Latency Chart, Live Event Stream, Busiest Nodes Table */}
      <div className="grid lower-grid">
        <Panel
          title="Throughput & latency"
          subtitle="LAST 2 MINUTES · /API/METRICS/HISTORY"
          headerRight={
            <div className="pill-tabs" role="tablist" aria-label="Chart metric selector">
              <button
                type="button"
                className={chartMetric === 'rps' ? 'active' : ''}
                onClick={() => setChartMetric('rps')}
              >
                RPS
              </button>
              <button
                type="button"
                className={chartMetric === 'p95' ? 'active' : ''}
                onClick={() => setChartMetric('p95')}
              >
                p95 ms
              </button>
            </div>
          }
        >
          <div style={{ display: 'flex', alignItems: 'baseline', gap: 10, marginBottom: 8 }}>
            <strong style={{ fontSize: 22, letterSpacing: '-0.05em' }}>
              {chartMetric === 'rps' ? `${latestRps.toFixed(1)} rps` : `${latestP95.toFixed(1)} ms`}
            </strong>
            <span className="small muted mono">
              {chartMetric === 'rps'
                ? `p95 ${latestP95.toFixed(0)} ms`
                : `throughput ${latestRps.toFixed(1)} rps`}
            </span>
          </div>
          {chartMetric === 'rps' ? (
            <AreaChart
              values={rpsValues}
              labels={['-120s', '-60s', 'NOW']}
              height={138}
              ariaLabel="Gateway throughput over last 2 minutes"
            />
          ) : (
            <LineChart
              values={p95Values}
              labels={['-120s', '-60s', 'NOW']}
              height={138}
              stroke="#66d7e8"
              ariaLabel="p95 latency over last 2 minutes"
            />
          )}
        </Panel>

        <Panel title="Live event stream" badge={`${state.events.length} LOGGED`}>
          <EventList events={state.events} maxItems={7} />
        </Panel>

        <Panel
          title="Busiest nodes (top 8)"
          subtitle="CLICK COLUMN TO SORT · CLICK ROW TO INSPECT"
          noBodyPad
        >
          <div className="table-wrap">
            <table className="data-table" aria-label="8 busiest managed nodes">
              <thead>
                <tr>
                  <th>
                    <button type="button" className="sort-th" onClick={() => toggleSort('name')}>
                      Node {sortBy === 'name' ? (sortAsc ? '↑' : '↓') : ''}
                    </button>
                  </th>
                  <th>
                    <button type="button" className="sort-th" onClick={() => toggleSort('cpu')}>
                      CPU {sortBy === 'cpu' ? (sortAsc ? '↑' : '↓') : ''}
                    </button>
                  </th>
                  <th>
                    <button type="button" className="sort-th" onClick={() => toggleSort('mem')}>
                      Mem {sortBy === 'mem' ? (sortAsc ? '↑' : '↓') : ''}
                    </button>
                  </th>
                  <th>
                    <button type="button" className="sort-th" onClick={() => toggleSort('lat')}>
                      Lat {sortBy === 'lat' ? (sortAsc ? '↑' : '↓') : ''}
                    </button>
                  </th>
                  <th>
                    <button type="button" className="sort-th" onClick={() => toggleSort('state')}>
                      State {sortBy === 'state' ? (sortAsc ? '↑' : '↓') : ''}
                    </button>
                  </th>
                </tr>
              </thead>
              <tbody>
                {busiestNodes.map((n) => (
                  <tr
                    key={n.name}
                    className={`clickable ${liveSelectedNode?.name === n.name ? 'selected' : ''}`}
                    onClick={() => setSelectedNode(n)}
                  >
                    <td>
                      <b>{n.name}</b>
                      <div className="muted" style={{ fontSize: 8 }}>
                        {n.role} · {n.zone}
                      </div>
                    </td>
                    <td className="mono">
                      {n.cpu_percent != null ? `${n.cpu_percent.toFixed(1)}%` : '—'}
                    </td>
                    <td className="mono">
                      {n.memory_mb != null ? `${n.memory_mb.toFixed(0)}M` : '—'}
                    </td>
                    <td className="mono">{n.last_latency_ms.toFixed(1)} ms</td>
                    <td>
                      <Badge tone={nodeStateTone(n.state)}>{n.state}</Badge>
                    </td>
                  </tr>
                ))}
                {busiestNodes.length === 0 && (
                  <tr>
                    <td colSpan={5} className="empty-note">
                      No managed nodes discovered yet.
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </Panel>
      </div>

      <NodeDetailDrawer
        node={liveSelectedNode}
        events={state.events}
        session={session}
        connectionMode={state.connectionMode}
        onClose={() => setSelectedNode(null)}
        onAfterKill={async () => {
          onRefresh();
        }}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
      />

      <GlobalOperationsModal
        open={globalMapOpen}
        onClose={() => setGlobalMapOpen(false)}
        zones={ov?.zones ?? []}
        partitionActive={partition.active}
        isSimulation={isSim}
      />
    </div>
  );
};
