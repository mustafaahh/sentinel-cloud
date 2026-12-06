import React, { useId, useState } from 'react';

export interface AreaChartProps {
  values: number[];
  labels?: string[];
  pointLabels?: string[];
  unit?: string;
  interactive?: boolean;
  height?: number;
  stroke?: string;
  ariaLabel?: string;
}

export const AreaChart: React.FC<AreaChartProps> = ({
  values,
  labels,
  pointLabels,
  unit = '',
  interactive = false,
  height = 145,
  stroke = '#a987ff',
  ariaLabel = 'Area chart',
}) => {
  const gradId = useId();
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const W = 520;
  const H = height;
  const pad = 10;
  const safeVals = values.length >= 2 ? values : values.length === 1 ? [values[0], values[0]] : [0, 0];
  const minVal = Math.min(...safeVals) * 0.8;
  const maxVal = Math.max(...safeVals, minVal + 1) * 1.12;
  const span = Math.max(1e-6, maxVal - minVal);

  const pts = safeVals.map((v, i) => {
    const x = pad + (i * (W - 2 * pad)) / Math.max(1, safeVals.length - 1);
    const y = H - pad - ((v - minVal) / span) * (H - 2 * pad);
    return [Number(x.toFixed(1)), Number(y.toFixed(1))] as const;
  });

  const lineD = pts.map(([x, y], i) => `${i === 0 ? 'M' : 'L'} ${x} ${y}`).join(' ');
  const areaD = `${lineD} L ${pts[pts.length - 1][0]} ${H - pad} L ${pts[0][0]} ${H - pad} Z`;
  const last = pts[pts.length - 1];
  const activeIdx = interactive && hoverIdx !== null && pts[hoverIdx] ? hoverIdx : null;
  const activePt = activeIdx !== null ? pts[activeIdx] : null;
  const activeVal = activeIdx !== null ? safeVals[activeIdx] : null;
  const activeLbl =
    activeIdx !== null
      ? (pointLabels?.[activeIdx] ?? labels?.[activeIdx] ?? `#${activeIdx + 1}`)
      : null;

  const handleMove = (e: React.MouseEvent<SVGSVGElement>) => {
    if (!interactive || !pts.length) return;
    const rect = e.currentTarget.getBoundingClientRect();
    if (!rect.width) return;
    const relX = ((e.clientX - rect.left) / rect.width) * W;
    const ratio = Math.max(0, Math.min(1, (relX - pad) / Math.max(1, W - 2 * pad)));
    const idx = Math.round(ratio * (pts.length - 1));
    setHoverIdx(idx);
  };

  return (
    <div style={{ position: 'relative' }}>
      {activeVal !== null && activePt && (
        <div className="chart-tooltip">
          <span className="mono">{activeVal.toFixed(2)}{unit ? ` ${unit}` : ''}</span>
          <small className="muted">{activeLbl}</small>
        </div>
      )}
      <svg
        className="svg-chart"
        viewBox={`0 0 ${W} ${H}`}
        style={{ height, cursor: interactive ? 'crosshair' : undefined }}
        role="img"
        aria-label={ariaLabel}
        onMouseMove={handleMove}
        onMouseLeave={() => interactive && setHoverIdx(null)}
      >
        <defs>
          <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor="#9b70ff" stopOpacity="0.4" />
            <stop offset="100%" stopColor="#9b70ff" stopOpacity="0" />
          </linearGradient>
        </defs>
        {[0, 1, 2, 3].map((i) => {
          const y = pad + (i * (H - 2 * pad)) / 3;
          return (
            <line
              key={i}
              x1={pad}
              y1={y}
              x2={W - pad}
              y2={y}
              stroke="var(--line)"
              strokeWidth={1}
            />
          );
        })}
        <path d={areaD} fill={`url(#${gradId})`} />
        <path d={lineD} fill="none" stroke={stroke} strokeWidth={2} strokeLinejoin="round" />
        {activePt ? (
          <>
            <line
              x1={activePt[0]}
              y1={pad}
              x2={activePt[0]}
              y2={H - pad}
              stroke="var(--violet)"
              strokeDasharray="3 3"
              strokeWidth={1.2}
            />
            <circle cx={activePt[0]} cy={activePt[1]} r={4.2} fill="#c9b2ff" stroke={stroke} strokeWidth={1.5} />
          </>
        ) : (
          <circle cx={last[0]} cy={last[1]} r={3.2} fill="#c9b2ff" />
        )}
      </svg>
      {labels && labels.length > 0 && (
        <div className="chart-labels">
          {labels.map((l, idx) => (
            <span key={idx}>{l}</span>
          ))}
        </div>
      )}
    </div>
  );
};
