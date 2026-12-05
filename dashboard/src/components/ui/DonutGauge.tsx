import React from 'react';

export interface DonutGaugeProps {
  value: number;
  max?: number;
  size?: number;
  strokeWidth?: number;
  label?: string;
  valueText?: string;
  color?: string;
}

export const DonutGauge: React.FC<DonutGaugeProps> = ({
  value,
  max = 100,
  size = 136,
  strokeWidth = 12,
  label = 'USED',
  valueText,
  color = 'var(--violet)',
}) => {
  const pct = max > 0 ? Math.max(0, Math.min(100, (value / max) * 100)) : 0;
  const r = (size - strokeWidth) / 2;
  const c = 2 * Math.PI * r;
  const dashOffset = c * (1 - pct / 100);

  return (
    <div className="donut-wrap" style={{ width: size, height: size }}>
      <svg
        width={size}
        height={size}
        viewBox={`0 0 ${size} ${size}`}
        role="img"
        aria-label={`${label}: ${valueText ?? `${pct.toFixed(0)}%`}`}
      >
        <circle
          cx={size / 2}
          cy={size / 2}
          r={r}
          fill="none"
          stroke="var(--surface3)"
          strokeWidth={strokeWidth}
        />
        <circle
          cx={size / 2}
          cy={size / 2}
          r={r}
          fill="none"
          stroke={color}
          strokeWidth={strokeWidth}
          strokeLinecap="round"
          strokeDasharray={c}
          strokeDashoffset={dashOffset}
          transform={`rotate(-90 ${size / 2} ${size / 2})`}
        />
      </svg>
      <div className="donut-center">
        <div>
          <b>{valueText ?? `${pct.toFixed(0)}%`}</b>
          <small>{label}</small>
        </div>
      </div>
    </div>
  );
};
