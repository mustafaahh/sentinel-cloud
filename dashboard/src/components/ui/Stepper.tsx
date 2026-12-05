import React from 'react';

export interface StepItem {
  label: string;
  caption?: string;
  status: 'done' | 'active' | 'pending';
}

export interface StepperProps {
  steps: StepItem[];
}

export const Stepper: React.FC<StepperProps> = ({ steps }) => (
  <div className="release-flow" role="list">
    {steps.map((s, idx) => (
      <div key={`${s.label}-${idx}`} className={`release-step ${s.status}`} role="listitem">
        <div className="release-node">
          {s.status === 'done' ? '✓' : s.status === 'active' ? '◌' : idx + 1}
        </div>
        <strong>{s.label}</strong>
        {s.caption && <small>{s.caption}</small>}
      </div>
    ))}
  </div>
);
