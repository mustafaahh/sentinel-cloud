import React, { useState } from 'react';
import type { ForecastPoint } from '../../types/p39.js';

export interface ForecastChartProps {
  points: ForecastPoint[];
  metric: 'cpu' | 'rps';
  threshold?: number;
}

export const ForecastChart: React.FC<ForecastChartProps> = ({
  points,
  metric,
  threshold,
}) => {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const W = 560;
  const H = 220;
  const padX = 14;
  const padY = 14;

  const safePts = points.length >= 2 ? points : points.length === 1 ? [points[0], points[0]] : [];
  const actuals = safePts.map((p) => (metric === 'cpu' ? p.cpu : p.rps));
  const preds = safePts.map((p) => (metric === 'cpu' ? p.predicted_cpu : p.forecast_rps));
  const lowers = safePts.map((p) => (metric === 'cpu' ? p.lower_cpu : p.lower_rps));
  const uppers = safePts.map((p) => (metric === 'cpu' ? p.upper_cpu : p.upper_rps));

  const allVals = [...actuals, ...preds, ...lowers, ...uppers, ...(threshold !== undefined ? [threshold] : [])];
  const minVal = Math.max(0, (allVals.length ? Math.min(...allVals) : 0) * 0.85);
  const maxVal = Math.max(minVal + 10, (allVals.length ? Math.max(...allVals) : 100) * 1.12);
  const span = Math.max(1e-6, maxVal - minVal);

  const toX = (i: number) => padX + (i * (W - 2 * padX)) / Math.max(1, safePts.length - 1);
  const toY = (v: number) => H - padY - ((v - minVal) / span) * (H - 2 * padY);

  const buildPath = (vals: number[]) =>
    vals.map((v, i) => `${i === 0 ? 'M' : 'L'} ${toX(i).toFixed(1)} ${toY(v).toFixed(1)}`).join(' ');

  const actualPath = buildPath(actuals);
  const predPath = buildPath(preds);
  const upperCoords = uppers.map((v, i) => `${toX(i).toFixed(1)},${toY(v).toFixed(1)}`);
  const lowerCoords = [...lowers]
    .reverse()
    .map((v, revIdx) => {
      const i = lowers.length - 1 - revIdx;
      return `${toX(i).toFixed(1)},${toY(v).toFixed(1)}`;
    });
  const bandPoints = [...upperCoords, ...lowerCoords].join(' ');

  const threshY = threshold !== undefined ? toY(threshold) : null;
  const activeIdx = hoverIdx !== null && safePts[hoverIdx] ? hoverIdx : null;

  const handleMove = (e: React.MouseEvent<SVGSVGElement>) => {
    if (!safePts.length) return;
    const rect = e.currentTarget.getBoundingClientRect();
    if (!rect.width) return;
    const relX = ((e.clientX - rect.left) / rect.width) * W;
    const ratio = Math.max(0, Math.min(1, (relX - padX) / Math.max(1, W - 2 * padX)));
    setHoverIdx(Math.round(ratio * (safePts.length - 1)));
  };

  if (safePts.length === 0) {
    return <div className="empty-note">Waiting for predictor samples (1s interval)...</div>;
  }

  const unit = metric === 'cpu' ? '%' : ' rps';
  const startLbl = safePts[0]?.time_iso ? new Date(safePts[0].time_iso).toLocaleTimeString([], { minute: '2-digit', second: '2-digit' }) : '-60s';
  const endLbl = safePts[safePts.length - 1]?.time_iso
    ? new Date(safePts[safePts.length - 1].time_iso).toLocaleTimeString([], { minute: '2-digit', second: '2-digit' })
    : 'NOW';

  return (
    <div style={{ position: 'relative' }}>
      {activeIdx !== null && (
        <div className="chart-tooltip">
          <span className="mono">
            Act {actuals[activeIdx].toFixed(1)}{unit} · Pred {preds[activeIdx].toFixed(1)}{unit}
          </span>
          <small className="muted mono">
            [{lowers[activeIdx].toFixed(1)}..{uppers[activeIdx].toFixed(1)}]
          </small>
        </div>
      )}
      <svg
        className="svg-chart"
        viewBox={`0 0 ${W} ${H}`}
        style={{ height: 240, cursor: 'crosshair' }}
        role="img"
        aria-label={`Demand forecast ${metric} with confidence band`}
        onMouseMove={handleMove}
        onMouseLeave={() => setHoverIdx(null)}
      >
        {[0, 1, 2, 3].map((i) => {
          const y = padY + (i * (H - 2 * padY)) / 3;
          return <line key={i} x1={padX} y1={y} x2={W - padX} y2={y} stroke="var(--line)" strokeWidth={1} />;
        })}
        {threshY !== null && threshY >= padY && threshY <= H - padY && (
          <line
            x1={padX}
            y1={threshY}
            x2={W - padX}
            y2={threshY}
            stroke="var(--amber)"
            strokeDasharray="4 4"
            strokeWidth={1.2}
          />
        )}
        <polygon points={bandPoints} fill="rgba(155, 112, 255, 0.16)" />
        <path d={actualPath} fill="none" stroke="var(--cyan)" strokeWidth={1.8} strokeDasharray="4 3" />
        <path d={predPath} fill="none" stroke="var(--violet)" strokeWidth={2.4} strokeLinejoin="round" />
        {activeIdx !== null && (
          <>
            <line
              x1={toX(activeIdx)}
              y1={padY}
              x2={toX(activeIdx)}
              y2={H - padY}
              stroke="var(--lav)"
              strokeDasharray="3 3"
              strokeWidth={1}
            />
            <circle cx={toX(activeIdx)} cy={toY(preds[activeIdx])} r={4} fill="var(--violet)" />
            <circle cx={toX(activeIdx)} cy={toY(actuals[activeIdx])} r={3.5} fill="var(--cyan)" />
          </>
        )}
      </svg>
      <div className="forecast-legend">
        <span><i style={{ background: 'var(--violet)' }} /> Forecast ({metric.toUpperCase()})</span>
        <span><i style={{ background: 'var(--cyan)' }} /> Actual</span>
        <span><i style={{ background: 'rgba(155, 112, 255, 0.4)' }} /> Lower / Upper band</span>
        {threshold !== undefined && <span><i style={{ background: 'var(--amber)' }} /> Scale-up {threshold}%</span>}
      </div>
      <div className="chart-labels">
        <span>{startLbl}</span>
        <span>+{safePts[safePts.length - 1]?.horizon_s ?? 15}s horizon</span>
        <span>{endLbl}</span>
      </div>
    </div>
  );
};
