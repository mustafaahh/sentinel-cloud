import React from 'react';

export interface LineChartProps {
  values: number[];
  labels?: string[];
  height?: number;
  stroke?: string;
  showDots?: boolean;
  ariaLabel?: string;
}

export const LineChart: React.FC<LineChartProps> = ({
  values,
  labels,
  height = 145,
  stroke = '#a987ff',
  showDots = false,
  ariaLabel = 'Line chart',
}) => {
  const W = 520;
  const H = height;
  const pad = 10;
  const safeVals = values.length >= 2 ? values : values.length === 1 ? [values[0], values[0]] : [0, 0];
  const minVal = Math.min(...safeVals) * 0.85;
  const maxVal = Math.max(...safeVals, minVal + 1) * 1.1;
  const span = Math.max(1e-6, maxVal - minVal);

  const pts = safeVals.map((v, i) => {
    const x = pad + (i * (W - 2 * pad)) / Math.max(1, safeVals.length - 1);
    const y = H - pad - ((v - minVal) / span) * (H - 2 * pad);
    return [Number(x.toFixed(1)), Number(y.toFixed(1))] as const;
  });

  const pathD = pts.map(([x, y], i) => `${i === 0 ? 'M' : 'L'} ${x} ${y}`).join(' ');
  const last = pts[pts.length - 1];

  return (
    <div>
      <svg
        className="svg-chart"
        viewBox={`0 0 ${W} ${H}`}
        style={{ height }}
        role="img"
        aria-label={ariaLabel}
      >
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
        <path d={pathD} fill="none" stroke={stroke} strokeWidth={2} strokeLinejoin="round" />
        {showDots
          ? pts.map(([x, y], i) => <circle key={i} cx={x} cy={y} r={2.5} fill={stroke} />)
          : <circle cx={last[0]} cy={last[1]} r={3.2} fill="#c9b2ff" />}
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
