import React, { useEffect, useMemo, useRef, useState } from 'react';
import type { ExperimentResultFile, ReplayResponse } from '../../types/p37_p38.js';
import { Badge, Panel } from '../ui/index.js';

export interface ReplayAndExperimentsProps {
  replay: ReplayResponse;
  experiments: ExperimentResultFile[];
  onDownloadExperimentsReport: () => void;
}

export const ReplayAndExperiments: React.FC<ReplayAndExperimentsProps> = ({
  replay,
  experiments,
  onDownloadExperimentsReport,
}) => {
  const incidentChoices = useMemo(() => {
    const base = [{ id: 'window-all', label: 'Last recorded replay window' }];
    for (const inc of replay.incidents ?? []) {
      base.push({
        id: inc.id,
        label: `${inc.title || inc.type || inc.id} (${inc.severity})`,
      });
    }
    return base;
  }, [replay.incidents]);

  const [selectedIncidentId, setSelectedIncidentId] = useState('window-all');
  const [sliderIdx, setSliderIdx] = useState<number>(Math.max(0, replay.samples.length - 1));
  const prevLenRef = useRef<number>(replay.samples.length);

  const samples = replay.samples ?? [];
  useEffect(() => {
    if (prevLenRef.current === 0 && samples.length > 0) {
      setSliderIdx(samples.length - 1);
    }
    prevLenRef.current = samples.length;
  }, [samples.length]);
  const safeIdx = samples.length ? Math.min(sliderIdx, samples.length - 1) : 0;
  const activeSample = samples[safeIdx];
  const nodeEntries = activeSample?.nodes ? Object.entries(activeSample.nodes) : [];

  // Experiment SVG dual-line builder (reactive vs predictive)
  const expFile = experiments[0];
  const chartModel = useMemo(() => {
    if (!expFile || !expFile.rows.length) return null;
    const rows = expFile.rows;
    const reactive = rows.filter((r) => r.mode === 'reactive');
    const predictive = rows.filter((r) => r.mode === 'predictive');
    const allP95 = rows.map((r) => Number(r.p95_ms || 0)).filter((v) => Number.isFinite(v));
    const maxY = Math.max(10, ...allP95);
    const W = 520;
    const H = 145;
    const pad = 12;

    const toPath = (series: Array<Record<string, string>>) => {
      if (!series.length) return '';
      return series
        .map((r, i) => {
          const x = pad + (i * (W - 2 * pad)) / Math.max(1, series.length - 1);
          const y = H - pad - (Number(r.p95_ms || 0) / maxY) * (H - 2 * pad);
          return `${i === 0 ? 'M' : 'L'} ${x.toFixed(1)} ${y.toFixed(1)}`;
        })
        .join(' ');
    };

    return {
      W,
      H,
      pad,
      maxY,
      reactivePath: toPath(reactive),
      predictivePath: toPath(predictive),
      reactiveCount: reactive.length,
      predictiveCount: predictive.length,
    };
  }, [expFile]);

  const handleSelectIncident = (incId: string) => {
    setSelectedIncidentId(incId);
    const inc = replay.incidents.find((i) => i.id === incId);
    if (inc?.start_ts && samples.length) {
      const idx = samples.findIndex((s) => s.timestamp >= (inc.start_ts ?? 0));
      if (idx >= 0) setSliderIdx(idx);
    }
  };

  return (
    <div style={{ display: 'grid', gap: 14 }}>
      <Panel
        title="Incident Replay"
        subtitle="Scrub historical /data/metrics.jsonl snapshots to inspect node states and latencies"
        badge={`${samples.length} FRAMES`}
      >
        <div style={{ display: 'grid', gap: 10 }}>
          <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap', alignItems: 'center' }}>
            <select
              className="input-ctrl"
              aria-label="Replay incident selector"
              value={selectedIncidentId}
              onChange={(e) => handleSelectIncident(e.target.value)}
              style={{ minWidth: 220 }}
            >
              {incidentChoices.map((c) => (
                <option key={c.id} value={c.id}>{c.label}</option>
              ))}
            </select>
            <input
              type="range"
              min={0}
              max={Math.max(0, samples.length - 1)}
              value={safeIdx}
              disabled={samples.length === 0}
              onChange={(e) => setSliderIdx(Number(e.target.value))}
              style={{ flex: 1, minWidth: 160 }}
              aria-label="Replay timeline scrubber"
            />
            <span className="mono small muted">
              {activeSample ? `${safeIdx + 1}/${samples.length}` : '0/0'}
            </span>
          </div>

          {activeSample ? (
            <>
              <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap' }}>
                <span className="tag mono">time: {activeSample.ts || new Date(activeSample.timestamp * 1000).toLocaleTimeString()}</span>
                <span className="tag mono">rps: {activeSample.rps.toFixed(1)}</span>
                <span className="tag mono">p95: {activeSample.p95_ms.toFixed(1)} ms</span>
                <span className="tag mono">p99: {activeSample.p99_ms.toFixed(1)} ms</span>
                <span className="tag mono">cpu: {activeSample.cpu_percent.toFixed(1)}%</span>
                <span className="tag mono">incidents: {activeSample.open_incidents_count ?? 0}</span>
              </div>
              {nodeEntries.length > 0 && (
                <div className="replay-nodes-grid">
                  {nodeEntries.map(([name, st]) => (
                    <div className="replay-node-chip" key={name}>
                      <span className="mono">{name}</span>
                      <Badge tone={st === 'healthy' ? 'ok' : st === 'failed' ? 'bad' : 'warn'}>
                        {st}
                      </Badge>
                    </div>
                  ))}
                </div>
              )}
            </>
          ) : (
            <div className="empty-note">Waiting for controller 2-second metrics persistence samples...</div>
          )}
        </div>
      </Panel>

      <Panel
        title="Experiment Benchmark Charts (CSV)"
        subtitle={expFile ? `${expFile.name} · ${expFile.row_count} benchmark rows` : 'Controller CSV results'}
        badge={expFile ? 'CSV LOADED' : 'NO CSV'}
        headerRight={
          <button type="button" className="secondary-btn" style={{ padding: '5px 9px', fontSize: 11 }} onClick={onDownloadExperimentsReport}>
            Export summary
          </button>
        }
      >
        {expFile && chartModel ? (
          <div style={{ display: 'grid', gap: 10 }}>
            <svg className="svg-chart" viewBox={`0 0 ${chartModel.W} ${chartModel.H}`} style={{ height: 145 }} role="img" aria-label="Reactive vs Predictive Scaling p95 Latency">
              {[0, 1, 2, 3].map((i) => {
                const y = chartModel.pad + (i * (chartModel.H - 2 * chartModel.pad)) / 3;
                return <line key={i} x1={chartModel.pad} y1={y} x2={chartModel.W - chartModel.pad} y2={y} stroke="var(--line)" strokeWidth={1} />;
              })}
              {chartModel.reactivePath && <path d={chartModel.reactivePath} fill="none" stroke="var(--amber)" strokeWidth={2} />}
              {chartModel.predictivePath && <path d={chartModel.predictivePath} fill="none" stroke="var(--green)" strokeWidth={2.2} />}
            </svg>
            <div style={{ display: 'flex', justifyContent: 'space-between', flexWrap: 'wrap', gap: 8, fontSize: 11 }}>
              <span style={{ color: 'var(--amber)' }}>● Reactive p95 (avg {expFile.summary.reactive?.avg_p95_ms ?? '—'} ms, peak {expFile.summary.reactive?.peak_p95_ms ?? '—'} ms)</span>
              <span style={{ color: 'var(--green)' }}>● Predictive p95 (avg {expFile.summary.predictive?.avg_p95_ms ?? '—'} ms, peak {expFile.summary.predictive?.peak_p95_ms ?? '—'} ms)</span>
            </div>
          </div>
        ) : (
          <div className="empty-note">No CSV experiment files found in experiments/results.</div>
        )}
      </Panel>
    </div>
  );
};
