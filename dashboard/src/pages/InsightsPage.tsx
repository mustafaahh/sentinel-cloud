import React, { useCallback, useEffect, useMemo, useState } from 'react';
import type { AssistantResponse, AuthSession, MetricsSummary, ModuleDef, SentinelState } from '../types/sentinel.js';
import type { AnomalyRecord, ExperimentResultFile, ReplayResponse, ReplaySample } from '../types/p37_p38.js';
import { ApiError, fetchAssistantExplain, fetchMetricsHistory } from '../lib/api.js';
import {
  ackAnomaly,
  dismissAnomaly,
  downloadTextReport,
  fetchAnomalies,
  fetchExperimentResults,
  fetchReplay,
} from '../lib/p37_p38Api.js';
import { canOperate } from '../lib/auth.js';
import { triggerTextDownload } from '../lib/download.js';
import { sampleAssistantExplain } from '../lib/sampleData.js';
import { SAMPLE_ANOMALIES, SAMPLE_EXPERIMENTS, SAMPLE_REPLAY } from '../lib/p37_p38SampleData.js';
import {
  AreaChart,
  Badge,
  ModuleStat,
  PageHero,
  Panel,
  SidePanelStack,
} from '../components/ui/index.js';
import { ReplayAndExperiments } from '../components/insights/ReplayAndExperiments.js';

export interface InsightsPageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

type MetricKey = 'rps' | 'p95_ms' | 'p99_ms' | 'cpu_percent' | 'error_rate';
type RangeKey = '5m' | '1h' | '24h';

const METRICS_META: Record<MetricKey, { label: string; unit: string }> = {
  rps: { label: 'Gateway RPS', unit: 'req/s' },
  p95_ms: { label: 'p95 Latency', unit: 'ms' },
  p99_ms: { label: 'p99 Latency', unit: 'ms' },
  cpu_percent: { label: 'API CPU Utilization', unit: '%' },
  error_rate: { label: 'Error Rate', unit: 'ratio' },
};

const RANGE_SECONDS: Record<RangeKey, number> = {
  '5m': 300,
  '1h': 3600,
  '24h': 86400,
};

export const InsightsPage: React.FC<InsightsPageProps> = ({
  moduleDef,
  session,
  state,
  onNotify,
  onUnauthorized,
}) => {
  const isSim = state.connectionMode === 'simulation';
  const canOp = canOperate(session);

  const [loading, setLoading] = useState(false);
  const [metric, setMetric] = useState<MetricKey>('p95_ms');
  const [range, setRange] = useState<RangeKey>('5m');
  const [anomalies, setAnomalies] = useState<AnomalyRecord[]>(() => (isSim ? SAMPLE_ANOMALIES : []));
  const [replay, setReplay] = useState<ReplayResponse>(() => (isSim ? SAMPLE_REPLAY : { from_ts: 0, to_ts: 0, count: 0, samples: [], events: [], incidents: [] }));
  const [experiments, setExperiments] = useState<ExperimentResultFile[]>(() => (isSim ? SAMPLE_EXPERIMENTS : []));
  const [explainStatus, setExplainStatus] = useState<AssistantResponse | null>(() => (isSim ? sampleAssistantExplain('status') : null));
  const [explainChanges, setExplainChanges] = useState<AssistantResponse | null>(() => (isSim ? sampleAssistantExplain('changes') : null));
  const [seriesPoints, setSeriesPoints] = useState<Array<ReplaySample | MetricsSummary>>([]);

  const loadAll = useCallback(
    async (showToast = false, quiet = false) => {
      if (isSim || !session.token) {
        setAnomalies(SAMPLE_ANOMALIES);
        setReplay(SAMPLE_REPLAY);
        setExperiments(SAMPLE_EXPERIMENTS);
        setExplainStatus(sampleAssistantExplain('status'));
        setExplainChanges(sampleAssistantExplain('changes'));
        setSeriesPoints(SAMPLE_REPLAY.samples);
        return;
      }
      if (!quiet) setLoading(true);
      try {
        const now = Math.floor(Date.now() / 1000);
        const span = RANGE_SECONDS[range];
        const rethrowAuth = (err: unknown) => {
          if (err instanceof ApiError && err.isUnauthorized) throw err;
          return null;
        };
        const [anomRes, repRes, expRes, histRes, stEx, chEx] = await Promise.all([
          fetchAnomalies(session.token).catch(rethrowAuth),
          fetchReplay(session.token, now - span, now + 5).catch(rethrowAuth),
          fetchExperimentResults(session.token).catch(rethrowAuth),
          fetchMetricsHistory(session.token, Math.min(600, span)).catch(rethrowAuth),
          fetchAssistantExplain(session.token, 'status').catch(rethrowAuth),
          fetchAssistantExplain(session.token, 'changes').catch(rethrowAuth),
        ]);
        const nextAnomalies = anomRes?.anomalies ?? [];
        const nextReplay = repRes ?? { from_ts: now - span, to_ts: now, count: 0, samples: [], events: [], incidents: [] };
        setAnomalies(nextAnomalies);
        setReplay(nextReplay);
        setExperiments(expRes?.files ?? []);
        setExplainStatus(stEx);
        setExplainChanges(chEx);
        setSeriesPoints(nextReplay.samples?.length ? nextReplay.samples : (histRes ?? []));
        if (showToast) {
          onNotify('Insights refreshed', `${nextAnomalies.length} z-score anomalies evaluated.`, 'green');
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
        if (showToast) {
          onNotify('Insights load failed', err instanceof Error ? err.message : 'Error', 'red');
        }
      } finally {
        if (!quiet) setLoading(false);
      }
    },
    [isSim, session.token, range, onNotify, onUnauthorized]
  );

  useEffect(() => {
    void loadAll(false);
  }, [loadAll]);

  const handleAnomalyAction = async (id: string, kind: 'ack' | 'dismiss') => {
    if (!canOp) return;
    const nextStatus = kind === 'ack' ? 'acknowledged' : 'dismissed';
    if (isSim || !session.token) {
      setAnomalies((prev) => prev.map((a) => (a.id === id ? { ...a, status: nextStatus } : a)));
      return;
    }
    try {
      const updated = kind === 'ack' ? await ackAnomaly(session.token, id) : await dismissAnomaly(session.token, id);
      setAnomalies((prev) => prev.map((a) => (a.id === id ? updated : a)));
      onNotify(`Anomaly ${nextStatus}`, `${updated.label} (${updated.z_score}σ) marked ${nextStatus}.`, 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Action failed', err instanceof Error ? err.message : 'Error', 'red');
    }
  };

  const handleBuildReport = async () => {
    try {
      const md =
        isSim || !session.token
          ? `# Sentinel SLA & Insights Report (Simulated)\n\nAnomalies: ${anomalies.length}\nReplay Samples: ${replay.samples.length}\n`
          : await downloadTextReport(session.token, '/api/sla/report.md');
      triggerTextDownload('sentinel-sla-insights-report.md', md, 'text/markdown;charset=utf-8');
      onNotify('Report built', 'Downloaded SLA & telemetry report (.md).', 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Report failed', err instanceof Error ? err.message : 'Error', 'red');
    }
  };

  const handleDownloadExperimentsReport = () => {
    const lines = ['# Sentinel Experiments Summary', ''];
    for (const f of experiments) {
      lines.push(`## ${f.name} (${f.row_count} rows)`, '', JSON.stringify(f.summary, null, 2), '');
    }
    triggerTextDownload('sentinel-experiments-summary.md', lines.join('\n'), 'text/markdown;charset=utf-8');
    onNotify('Experiments exported', 'Saved CSV experiments summary Markdown.', 'green');
  };

  const chartPoints = useMemo(() => {
    const src = seriesPoints.length ? seriesPoints : state.metricsHistory;
    const maxBuckets = 60;
    const sampled =
      src.length <= maxBuckets
        ? src
        : Array.from({ length: maxBuckets }, (_, i) =>
            src[Math.min(src.length - 1, Math.round((i * (src.length - 1)) / (maxBuckets - 1)))]
          );
    return sampled.map((p) => {
      const rec = p as unknown as Record<string, unknown>;
      const val = Number(rec[metric] ?? 0);
      const ts = rec.ts || rec.time || rec.timestamp;
      const lbl =
        typeof ts === 'string' && ts.includes('T')
          ? new Date(ts).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' })
          : typeof ts === 'number'
            ? new Date(ts * 1000).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' })
            : String(ts || '');
      return { val: Number.isFinite(val) ? val : 0, lbl };
    });
  }, [seriesPoints, state.metricsHistory, metric]);

  const openAnomalies = anomalies.filter((a) => a.status === 'open').length;
  const avgConfidence = anomalies.length
    ? `${(anomalies.reduce((s, a) => s + a.confidence, 0) / anomalies.length).toFixed(1)}%`
    : '100%';

  return (
    <div>
      <PageHero
        eyebrow="SENTINEL / MODULE 07 · INTELLIGENCE"
        title="Predictive Intelligence"
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        onRefresh={() => void loadAll(true)}
        refreshing={loading}
        primaryLabel="Build report"
        onPrimaryAction={() => void handleBuildReport()}
        badgeText={isSim ? 'SIMULATED' : undefined}
      />

      <div className="kpi-trio">
        <ModuleStat
          label="Replay samples"
          value={seriesPoints.length}
          detail={`2s interval persistence (${range} window)`}
        />
        <ModuleStat
          label="Anomalies detected"
          value={anomalies.length}
          detail={`${openAnomalies} open (|z| >= 2.5σ)`}
        />
        <ModuleStat
          label="Z-score confidence"
          value={avgConfidence}
          detail={experiments[0]?.name ? `Benchmarks: ${experiments[0].name}` : 'Statistical baseline'}
        />
      </div>

      <div className="workspace-grid">
        <div style={{ display: 'grid', gap: 14, alignContent: 'start' }}>
          <Panel
            title="Signal Explorer"
            subtitle={`Hover over ${METRICS_META[metric].label} (${METRICS_META[metric].unit}) to inspect exact timestamps`}
            badge={range.toUpperCase()}
          >
            <div style={{ display: 'flex', justifyContent: 'space-between', flexWrap: 'wrap', gap: 8, marginBottom: 12 }}>
              <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
                {(Object.keys(METRICS_META) as MetricKey[]).map((m) => (
                  <button
                    key={m}
                    type="button"
                    className={metric === m ? 'primary-btn' : 'secondary-btn'}
                    style={{ padding: '5px 10px', fontSize: 11 }}
                    onClick={() => setMetric(m)}
                  >
                    {METRICS_META[m].label}
                  </button>
                ))}
              </div>
              <div style={{ display: 'flex', gap: 6 }}>
                {(['5m', '1h', '24h'] as RangeKey[]).map((r) => (
                  <button
                    key={r}
                    type="button"
                    className={range === r ? 'primary-btn' : 'secondary-btn'}
                    style={{ padding: '5px 9px', fontSize: 11 }}
                    onClick={() => setRange(r)}
                  >
                    {r === '5m' ? '5 min' : r === '1h' ? '1 hr' : '24 hr'}
                  </button>
                ))}
              </div>
            </div>

            <AreaChart
              values={chartPoints.map((c) => c.val)}
              pointLabels={chartPoints.map((c) => c.lbl)}
              labels={
                chartPoints.length >= 2
                  ? [chartPoints[0].lbl, chartPoints[Math.floor(chartPoints.length / 2)].lbl, chartPoints[chartPoints.length - 1].lbl]
                  : []
              }
              unit={METRICS_META[metric].unit}
              interactive
              height={175}
              ariaLabel={`${METRICS_META[metric].label} explorer chart`}
            />
          </Panel>

          <ReplayAndExperiments
            replay={replay}
            experiments={experiments}
            onDownloadExperimentsReport={handleDownloadExperimentsReport}
          />
        </div>

        <SidePanelStack>
          <Panel
            title="Anomaly Register"
            subtitle="Statistical z-score deviations detected on controller metrics"
            badge={`${openAnomalies} OPEN`}
          >
            <div style={{ display: 'grid', gap: 10 }}>
              {anomalies.map((a) => (
                <div
                  key={a.id}
                  style={{
                    border: '1px solid var(--line)',
                    borderRadius: 10,
                    padding: 10,
                    background: 'var(--surface2)',
                    display: 'grid',
                    gap: 6,
                  }}
                >
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 6 }}>
                    <strong style={{ fontSize: 12 }}>{a.label}</strong>
                    <Badge tone={a.severity === 'critical' ? 'bad' : a.status === 'open' ? 'warn' : 'ok'}>
                      {a.status === 'open' ? `${a.z_score > 0 ? '+' : ''}${a.z_score}σ` : a.status.toUpperCase()}
                    </Badge>
                  </div>
                  <div className="small muted">{a.message}</div>
                  <div className="small muted mono">
                    Confidence {a.confidence}% · Delta {a.change_pct > 0 ? '+' : ''}{a.change_pct}%
                  </div>
                  {canOp && a.status === 'open' && (
                    <div style={{ display: 'flex', gap: 6 }}>
                      <button
                        type="button"
                        className="primary-btn"
                        style={{ padding: '4px 8px', fontSize: 10 }}
                        onClick={() => void handleAnomalyAction(a.id, 'ack')}
                      >
                        Acknowledge
                      </button>
                      <button
                        type="button"
                        className="secondary-btn"
                        style={{ padding: '4px 8px', fontSize: 10 }}
                        onClick={() => void handleAnomalyAction(a.id, 'dismiss')}
                      >
                        Dismiss
                      </button>
                    </div>
                  )}
                </div>
              ))}
              {anomalies.length === 0 && (
                <div className="empty-note">No |z| &gt;= 2.5σ telemetry deviations detected across recent samples.</div>
              )}
            </div>
          </Panel>

          <Panel title="Intelligence Notes" subtitle="Rule-based provenance from controller telemetry" badge="PROVENANCE">
            <div style={{ display: 'grid', gap: 10 }}>
              {[explainStatus, explainChanges]
                .filter((ex): ex is AssistantResponse => Boolean(ex))
                .map((ex) => (
                <div
                  key={ex.topic}
                  style={{
                    border: '1px solid var(--line)',
                    borderRadius: 10,
                    padding: 10,
                    background: 'var(--surface2)',
                  }}
                >
                  <strong style={{ fontSize: 12 }}>{ex.title}</strong>
                  <p className="small muted" style={{ marginTop: 4, marginBottom: 6 }}>{ex.text}</p>
                  <div className="provenance-chips">
                    {ex.provenance.slice(0, 5).map((p, idx) => (
                      <span className="tag mono" key={idx}>
                        {p.kind}:{p.name || p.type || p.id}
                        {p.value !== undefined ? `=${String(p.value)}` : ''}
                      </span>
                    ))}
                  </div>
                </div>
              ))}
              {!explainStatus && !explainChanges && (
                <div className="empty-note">Loading live intelligence notes from controller telemetry...</div>
              )}
            </div>
          </Panel>
        </SidePanelStack>
      </div>
    </div>
  );
};
