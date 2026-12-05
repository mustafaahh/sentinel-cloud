import React from 'react';

export type BadgeTone = 'ok' | 'warn' | 'bad' | 'info' | 'neutral';

export interface BadgeProps {
  tone?: BadgeTone;
  dot?: boolean;
  children: React.ReactNode;
}

export const Badge: React.FC<BadgeProps> = ({ tone = 'neutral', dot = true, children }) => {
  if (tone === 'neutral') {
    return <span className="tag">{children}</span>;
  }
  return <span className={`status ${dot ? 'dot' : ''} ${tone}`}>{children}</span>;
};
