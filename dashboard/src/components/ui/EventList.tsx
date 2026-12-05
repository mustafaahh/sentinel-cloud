import React from 'react';
import type { SentinelEvent } from '../../types/sentinel.js';

export interface EventListProps {
  events: SentinelEvent[];
  maxItems?: number;
  emptyMessage?: string;
}

function severityColor(severity: string): string {
  const s = severity.toLowerCase();
  if (s === 'critical' || s === 'error') return 'var(--red)';
  if (s === 'warning' || s === 'warn') return 'var(--amber)';
  return 'var(--green)';
}

function formatEventTime(ts: string): string {
  if (!ts) return '';
  const d = new Date(ts);
  if (Number.isNaN(d.getTime())) return ts;
  return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
}

export const EventList: React.FC<EventListProps> = ({
  events,
  maxItems = 10,
  emptyMessage = 'No events recorded yet.',
}) => {
  const items = events.slice(0, maxItems);
  if (!items.length) {
    return <div className="empty-note">{emptyMessage}</div>;
  }

  return (
    <div className="event-list">
      {items.map((evt) => (
        <div className="event" key={evt.id}>
          <span
            className="event-dot"
            style={{ background: severityColor(evt.severity) }}
            aria-hidden="true"
          />
          <div>
            <strong>{evt.type}</strong>
            <small>
              {evt.node ? `${evt.node} · ` : ''}
              {evt.message}
            </small>
          </div>
          <time>{formatEventTime(evt.ts || evt.time || '')}</time>
        </div>
      ))}
    </div>
  );
};
