import React from 'react';

export interface ProgressBarProps {
  value: number;
  max?: number;
  label?: string;
  valueText?: string;
  meta?: string;
  tone?: 'violet' | 'amber' | 'green' | 'red' | 'cyan';
}

export const ProgressBar: React.FC<ProgressBarProps> = ({
  value,
  max = 100,
  label,
  valueText,
  meta,
  tone = 'violet',
}) => {
  const pct = max > 0 ? Math.max(0, Math.min(100, (value / max) * 100)) : 0;
  return (
    <div className="progress-wrap">
      {(label || valueText) && (
        <div className="progress-row">
          <span>{label}</span>
          <span className="mono">{valueText ?? `${pct.toFixed(0)}%`}</span>
        </div>
      )}
      <div
        className="progress-track"
        role="progressbar"
        aria-valuenow={Math.round(pct)}
        aria-valuemin={0}
        aria-valuemax={100}
      >
        <span className={`progress-fill tone-${tone}`} style={{ width: `${pct}%` }} />
      </div>
      {meta && <div className="small muted mono">{meta}</div>}
    </div>
  );
};
