import React, { useState } from 'react';
import type {
  AuthSession,
  ConnectionMode,
  OverviewData,
  SentinelEvent,
} from '../../types/sentinel.js';
import { ApiError, triggerChaosAction } from '../../lib/api.js';
import { canTriggerChaos } from '../../lib/auth.js';
import { EventList, Badge } from '../ui/index.js';
import { Modal } from './Modal.js';

export interface AlertsModalProps {
  open: boolean;
  onClose: () => void;
  session: AuthSession;
  connectionMode: ConnectionMode;
  overview: OverviewData | null;
  events: SentinelEvent[];
  onDiagnoseAi: () => void;
  onAfterRecovery: () => Promise<void>;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

export const AlertsModal: React.FC<AlertsModalProps> = ({
  open,
  onClose,
  session,
  connectionMode,
  overview,
  events,
  onDiagnoseAi,
  onAfterRecovery,
  onNotify,
  onUnauthorized,
}) => {
  const [recovering, setRecovering] = useState(false);
  const canRecover = canTriggerChaos(session);

  const openIncidents = overview?.open_incidents ?? [];
  const critCount = overview?.critical_incidents_count ?? 0;
  const warnCount = overview?.warning_incidents_count ?? 0;
  const p95 = overview?.p95_ms ?? 0;
  const avail = overview?.availability_pct ?? 100;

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

  return (
    <Modal
      open={open}
      onClose={onClose}
      eyebrow="INCIDENT COMMAND & ALERTS"
      title={`Open incidents (${openIncidents.length})`}
    >
      <div
        style={{
          display: 'grid',
          gridTemplateColumns: 'repeat(3, minmax(0, 1fr))',
          gap: 10,
          marginBottom: 14,
        }}
      >
        <div className="module-stat">
          <label>Open incidents</label>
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

      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 8 }}>
        <strong style={{ fontSize: 11 }}>Unresolved warning &amp; critical alerts</strong>
        <Badge tone={critCount > 0 ? 'bad' : warnCount > 0 ? 'warn' : 'ok'}>
          {critCount > 0 ? 'CRITICAL' : warnCount > 0 ? 'WARNING' : 'NOMINAL'}
        </Badge>
      </div>

      <EventList
        events={openIncidents.length > 0 ? openIncidents : events.slice(0, 5)}
        maxItems={8}
        emptyMessage="No unresolved warning or critical incidents."
      />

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
