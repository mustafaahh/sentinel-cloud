import React from 'react';

export interface PanelProps {
  title: string;
  subtitle?: string;
  badge?: React.ReactNode;
  headerRight?: React.ReactNode;
  noBodyPad?: boolean;
  className?: string;
  children: React.ReactNode;
}

export const Panel: React.FC<PanelProps> = ({
  title,
  subtitle,
  badge,
  headerRight,
  noBodyPad = false,
  className = '',
  children,
}) => (
  <section className={`panel ${className}`.trim()}>
    <div className="panel-head">
      <div>
        <div className="panel-title">{title}</div>
        {subtitle && <div className="panel-kicker">{subtitle}</div>}
      </div>
      <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
        {headerRight}
        {typeof badge === 'string' ? <span className="tag">{badge}</span> : badge}
      </div>
    </div>
    {noBodyPad ? children : <div className="panel-body">{children}</div>}
  </section>
);
