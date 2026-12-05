import React from 'react';

export interface EmptyStateProps {
  icon?: string;
  title: string;
  description: string;
  actionLabel?: string;
  onAction?: () => void;
  actionDisabled?: boolean;
  children?: React.ReactNode;
}

export const EmptyState: React.FC<EmptyStateProps> = ({
  icon = '◈',
  title,
  description,
  actionLabel,
  onAction,
  actionDisabled = false,
  children,
}) => (
  <section className="empty-state">
    <div className="empty-icon" aria-hidden="true">
      {icon}
    </div>
    <h3>{title}</h3>
    <p>{description}</p>
    {actionLabel && onAction && (
      <button
        type="button"
        className="secondary-btn"
        onClick={onAction}
        disabled={actionDisabled}
      >
        {actionLabel}
      </button>
    )}
    {children}
  </section>
);
