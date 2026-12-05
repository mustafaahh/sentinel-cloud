import React from 'react';

export interface ModuleStatProps {
  label: string;
  value: string | number;
  detail?: string;
}

export const ModuleStat: React.FC<ModuleStatProps> = ({ label, value, detail }) => (
  <div className="module-stat">
    <label>{label}</label>
    <strong>{value}</strong>
    {detail && <small>{detail}</small>}
  </div>
);
