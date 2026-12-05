import React from 'react';

export interface SidePanelStackProps {
  children: React.ReactNode;
  className?: string;
}

/** Vertical stack for a module's single right-hand side column (never side-by-side panels). */
export const SidePanelStack: React.FC<SidePanelStackProps> = ({ children, className = '' }) => (
  <aside className={`workspace-side ${className}`.trim()}>{children}</aside>
);
