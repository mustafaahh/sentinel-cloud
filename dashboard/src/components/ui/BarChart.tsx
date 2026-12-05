import React from 'react';

export interface BarDatum {
  label: string;
  value: number;
  color?: string;
}

export interface BarChartProps {
  data: BarDatum[];
  height?: number;
  ariaLabel?: string;
}

export const BarChart: React.FC<BarChartProps> = ({
  data,
  height = 145,
  ariaLabel = 'Bar chart',
}) => {
  const W = 520;
  const H = height;
  const padX = 14;
  const padY = 12;
  const items = data.length ? data : [{ label: '—', value: 0 }];
  const maxVal = Math.max(...items.map((d) => d.value), 1);
  const slotW = (W - 2 * padX) / items.length;
  const barW = Math.min(44, Math.max(10, slotW * 0.58));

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
          const y = padY + (i * (H - 2 * padY)) / 3;
          return (
            <line
              key={i}
              x1={padX}
              y1={y}
              x2={W - padX}
              y2={y}
              stroke="var(--line)"
              strokeWidth={1}
            />
          );
        })}
        {items.map((d, i) => {
          const barH = Math.max(2, ((d.value / maxVal) * (H - 2 * padY)));
          const x = padX + i * slotW + (slotW - barW) / 2;
          const y = H - padY - barH;
          return (
            <rect
              key={`${d.label}-${i}`}
              x={x}
              y={y}
              width={barW}
              height={barH}
              rx={4}
              fill={d.color || 'var(--violet)'}
            />
          );
        })}
      </svg>
      <div className="chart-labels">
        {items.map((d, i) => (
          <span key={i}>{d.label}</span>
        ))}
      </div>
    </div>
  );
};
