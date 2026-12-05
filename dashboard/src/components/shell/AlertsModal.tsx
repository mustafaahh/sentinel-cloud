import React, { useState } from 'react';
import type {
  AuthSession,
  ConnectionMode,
  OverviewData,
  SentinelEvent,
} from '../../types/sentinel.js';
import { acknowledgeIncidents, ApiError, triggerChaosAction } from '../../lib/api.js';
import { canOperate, canTriggerChaos } from '../../lib/auth.js';
import { Badge } from '../ui/index.js';
import { Modal } from './Modal.js';

export interface AlertsModalProps {
  open: boolean;
  onClose: () => void;
  session: AuthSession;
  connectionMode: ConnectionMode;
  overview: OverviewData | null;
  events: SentinelEvent[];
  acknowledgedIds: string[];
  onLocalAcknowledge: (ids: string[]) => void;
  onDiagnoseAi: () => void;
  onAfterRecovery: () => Promise<void>;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

function severityDotColor(severity: string): string {
  const s = severity.toLowerCase();
  if (s === 'critical' || s === 'error') return 'var(--red)';
  if (s === 'warning' || s === 'warn') return 'var(--amber)';
  return 'var(--green)';
}

function formatTime(ts: string): string {
  if (!ts) return '';
  const d = new Date(ts);
  if (Number.isNaN(d.getTime())) return ts;
  return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
}

export const AlertsModal: React.FC<AlertsModalProps> = ({
  open,
  onClose,
  session,
  connectionMode,
  overview,
  events,
  acknowledgedIds,
  onLocalAcknowledge,
  onDiagnoseAi,
  onAfterRecovery,
  onNotify,
  onUnauthorized,
}) => {
  const [recovering, setRecovering] = useState(false);
  const [ackingId, setAckingId] = useState<string | null>(null);
  const canAck = canOperate(session);
  const canRecover = canTriggerChaos(session);
  const ackSet = new Set(acknowledgedIds);

  const openIncidents = (overview?.open_incidents ?? []).filter((e) => !ackSet.has(e.id));
  const critCount = openIncidents.filter((e) => e.severity.toLowerCase() === 'critical').length;
  const warnCount = openIncidents.filter((e) => e.severity.toLowerCase() === 'warning').length;
  const p95 = overview?.p95_ms ?? 0;
  const avail = overview?.availability_pct ?? 100;

  const handleAcknowledge = async (eventId?: string) => {
    const key = eventId ?? '__all__';
    setAckingId(key);
    if (connectionMode === 'simulation' || !session.token) {
      const ids = eventId ? [eventId] : openIncidents.map((i) => i.id);
      onLocalAcknowledge(ids);
      onNotify('Alert acknowledged', eventId ? 'Incident dismissed locally.' : 'All simulated alerts dismissed.', 'green');
      setAckingId(null);
      return;
    }

    try {
      await acknowledgeIncidents(
        session.token,
        eventId ? { event_id: eventId } : { all: true }
      );
      onNotify(
        'Alert acknowledged',
        eventId ? 'Incident acknowledged on controller.' : 'All open alerts acknowledged.',
        'green'
      );
      await onAfterRecovery();
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify(
        'Acknowledge failed',
        err instanceof Error ? err.message : 'Unable to acknowledge incident',
        'red'
      );
    } finally {
      setAckingId(null);
    }
  };

  const handleRecoverAll = async () => {
    if (!canRecover || connectionMode === 'simulation' || !session.token) return;
    setRecovering(true);
    try {
      await triggerChaosAction(session.token, 'recover_all');
      onNotify('Recovery executed', 'All chaos faults and partitions cleared.', 'green');
      await onAfterRecovery();
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify(
        'Recovery failed',
        err instanceof Error ? err.message : 'Unable to execute recover_all',
        'red'
      );
    } finally {
      setRecovering(false);
    }
  };

  const displayList = openIncidents.length > 0 ? openIncidents : events.slice(0, 5);
  const showingIncidents = openIncidents.length > 0;

  return (
    <Modal
      open={open}
      onClose={onClose}
      eyebrow="NOTIFICATION CENTER"
      title={`Open alerts (${openIncidents.length})`}
    >
      <div className="metric-strip" style={{ marginBottom: 14 }}>
        <div className="module-stat">
          <label>Open alerts</label>
          <strong>{openIncidents.length}</strong>
          <small>
            {critCount} critical · {warnCount} warning
          </small>
        </div>
        <div className="module-stat">
          <label>Availability</label>
          <strong>{avail.toFixed(2)}%</strong>
          <small>SLA: {overview?.sla_status ?? 'ok'}</small>
        </div>
        <div className="module-stat">
          <label>p95 latency</label>
          <strong>{p95.toFixed(0)} ms</strong>
          <small>{overview?.active_faults_count ?? 0} active fault(s)</small>
        </div>
      </div>

      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8, marginBottom: 8, flexWrap: 'wrap' }}>
        <strong style={{ fontSize: 11 }}>
          {showingIncidents ? 'Unresolved warning & critical alerts' : 'Recent telemetry stream'}
        </strong>
        <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
          <Badge tone={critCount > 0 ? 'bad' : warnCount > 0 ? 'warn' : 'ok'}>
            {critCount > 0 ? 'CRITICAL' : warnCount > 0 ? 'WARNING' : 'NOMINAL'}
          </Badge>
          {canAck && showingIncidents && (
            <button
              type="button"
              className="secondary-btn"
              style={{ padding: '5px 9px', fontSize: 10 }}
              disabled={ackingId !== null}
              onClick={() => void handleAcknowledge()}
            >
              {ackingId === '__all__' ? 'Acknowledging...' : 'Acknowledge all'}
            </button>
          )}
        </div>
      </div>

      {displayList.length === 0 ? (
        <div className="empty-note">No unresolved warning or critical alerts.</div>
      ) : (
        <div className="event-list">
          {displayList.slice(0, 10).map((evt) => (
            <div className="event" key={evt.id}>
              <span
                className="event-dot"
                style={{ background: severityDotColor(evt.severity) }}
                aria-hidden="true"
              />
              <div>
                <strong>
                  {evt.type}
                  {evt.count && evt.count > 1 ? ` (×${evt.count})` : ''}
                </strong>
                <small>
                  {evt.node ? `${evt.node} · ` : ''}
                  {evt.message}
                </small>
              </div>
              <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
                <time>{formatTime(evt.ts || evt.time || '')}</time>
                {canAck && showingIncidents && (
                  <button
                    type="button"
                    className="secondary-btn"
                    style={{ padding: '4px 8px', fontSize: 9 }}
                    disabled={ackingId !== null}
                    onClick={() => void handleAcknowledge(evt.id)}
                  >
                    {ackingId === evt.id ? '...' : 'Acknowledge'}
                  </button>
                )}
              </div>
            </div>
          ))}
        </div>
      )}

      <div className="divider" />
      <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
        <button type="button" className="primary-btn" onClick={onDiagnoseAi}>
          Ask AI companion
        </button>
        {canRecover && (
          <button
            type="button"
            className="secondary-btn"
            disabled={recovering || connectionMode === 'simulation'}
            onClick={() => void handleRecoverAll()}
          >
            {recovering ? 'Recovering...' : 'Recover everything'}
          </button>
        )}
      </div>
    </Modal>
  );
};
