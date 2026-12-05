import React from 'react';

export interface PageHeroProps {
  eyebrow: string;
  title: string;
  description: string;
  watermark?: string;
  onRefresh?: () => void;
  refreshing?: boolean;
  refreshLabel?: string;
  primaryLabel?: string;
  onPrimaryAction?: () => void;
  primaryDisabled?: boolean;
  primaryHidden?: boolean;
  badgeText?: string;
  children?: React.ReactNode;
}

export const PageHero: React.FC<PageHeroProps> = ({
  eyebrow,
  title,
  description,
  watermark = '◈',
  onRefresh,
  refreshing = false,
  refreshLabel = '↻ Refresh',
  primaryLabel,
  onPrimaryAction,
  primaryDisabled = false,
  primaryHidden = false,
  badgeText,
  children,
}) => (
  <header className="module-hero">
    <div className="hero-index">{eyebrow}</div>
    <h1>{title}</h1>
    <p>{description}</p>
    <div className="module-actions">
      {onRefresh && (
        <button type="button" className="secondary-btn" onClick={onRefresh} disabled={refreshing}>
          {refreshing ? '↻ Refreshing...' : refreshLabel}
        </button>
      )}
      {!primaryHidden && primaryLabel && onPrimaryAction && (
        <button
          type="button"
          className="primary-btn"
          onClick={onPrimaryAction}
          disabled={primaryDisabled}
        >
          {primaryLabel}
        </button>
      )}
      {badgeText && <span className="tag">{badgeText}</span>}
      {children}
    </div>
    <div className="hero-watermark" aria-hidden="true">
      {watermark}
    </div>
  </header>
);
