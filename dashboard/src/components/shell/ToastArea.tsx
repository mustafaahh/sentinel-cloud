import React from 'react';
import type { ToastItem } from '../../types/sentinel.js';

export interface ToastAreaProps {
  toasts: ToastItem[];
  onDismiss?: (id: string) => void;
}

export const ToastArea: React.FC<ToastAreaProps> = ({ toasts, onDismiss }) => (
  <div className="toast-area" id="toastArea" aria-live="polite">
    {toasts.map((t) => (
      <div
        key={t.id}
        className={`toast ${t.tone ? `tone-${t.tone}` : ''}`.trim()}
        onClick={() => onDismiss?.(t.id)}
        role="status"
      >
        <strong>{t.title}</strong>
        <span>{t.message}</span>
      </div>
    ))}
  </div>
);
