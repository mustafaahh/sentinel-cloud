import React from 'react';

export interface KpiCardProps {
  label: string;
  value: string | number;
  footnote?: React.ReactNode;
  trend?: 'up' | 'down' | 'neutral';
  icon?: string;
}

export const KpiCard: React.FC<KpiCardProps> = ({
  label,
  value,
  footnote,
  trend = 'neutral',
  icon = '↗',
}) => {
  const trendClass = trend === 'up' ? 'trend-up' : trend === 'down' ? 'trend-down' : '';
  return (
    <div className="panel kpi">
      <svg
        className="kpi-accent"
        width="96"
        height="84"
        viewBox="0 0 96 84"
        aria-hidden="true"
      >
        <rect
          x="18"
          y="-36"
          width="100"
          height="100"
          fill="none"
          stroke="#a37bff18"
          strokeWidth="1"
          transform="rotate(35 68 14)"
        />
      </svg>
      <div className="kpi-top">
        <span>{label}</span>
        <span className="muted" aria-hidden="true">
          {icon}
        </span>
      </div>
      <div className="kpi-value">{value}</div>
      {footnote && (
        <div className="kpi-foot">
          {trendClass ? <span className={trendClass}>{footnote}</span> : footnote}
        </div>
      )}
    </div>
  );
};
