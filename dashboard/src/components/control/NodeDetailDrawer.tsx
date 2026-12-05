import React, { useState } from 'react';
import type { AuthSession, ConnectionMode, NodeInfo, SentinelEvent } from '../../types/sentinel.js';
import { ApiError, killNode, triggerChaosAction } from '../../lib/api.js';
import { canTriggerChaos } from '../../lib/auth.js';
import { Badge, EventList, ProgressBar } from '../ui/index.js';
import { Drawer } from '../shell/Drawer.js';

export interface NodeDetailDrawerProps {
  node: NodeInfo | null;
  events: SentinelEvent[];
  session: AuthSession;
  connectionMode: ConnectionMode;
  onClose: () => void;
  onAfterKill: () => Promise<void>;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

function stateTone(state: string): 'ok' | 'warn' | 'bad' | 'info' {
  const s = state.toLowerCase();
  if (s === 'healthy') return 'ok';
  if (s === 'failed' || s === 'replacing') return 'bad';
  if (s === 'suspect' || s === 'starting' || s === 'draining') return 'warn';
  return 'info';
}

export const NodeDetailDrawer: React.FC<NodeDetailDrawerProps> = ({
  node,
  events,
  session,
  connectionMode,
  onClose,
  onAfterKill,
  onNotify,
  onUnauthorized,
}) => {
  const [confirmKill, setConfirmKill] = useState(false);
  const [killing, setKilling] = useState(false);
  const canKill = canTriggerChaos(session);
  const isSim = connectionMode === 'simulation';

  const nodeEvents = node
    ? events.filter((e) => e.node === node.name || e.message.includes(node.name)).slice(0, 8)
    : [];

  const handleKill = async () => {
    if (!node || !canKill || isSim || !session.token) return;
    setKilling(true);
    try {
      if (node.role === 'cache') {
        await triggerChaosAction(session.token, 'kill_cache', { duration_s: 15 });
      } else {
        await killNode(session.token, node.name);
      }
      onNotify('Node stopped', `Stop signal sent to ${node.name}.`, 'amber');
      setConfirmKill(false);
      await onAfterKill();
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify(
        'Kill failed',
        err instanceof Error ? err.message : `Failed to stop ${node.name}`,
        'red'
      );
    } finally {
      setKilling(false);
    }
  };

  return (
    <Drawer
      open={Boolean(node)}
      onClose={() => {
        setConfirmKill(false);
        onClose();
      }}
      eyebrow={`NODE INSPECTOR · ${(node?.role ?? 'node').toUpperCase()}`}
      title={node?.name ?? 'Node details'}
    >
      {node && (
        <div style={{ display: 'grid', gap: 14 }}>
          <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', alignItems: 'center' }}>
            <Badge tone={stateTone(node.state)}>{node.state.toUpperCase()}</Badge>
            <span className="tag">role: {node.role}</span>
            <span className="tag">zone: {node.zone}</span>
            {node.app && <span className="tag">app: {node.app}</span>}
            {isSim && <span className="tag">SIMULATED</span>}
          </div>

          <div className="metric-strip">
            <div className="module-stat">
              <label>CPU</label>
              <strong>{node.cpu_percent != null ? `${node.cpu_percent.toFixed(1)}%` : '—'}</strong>
              <small>container usage</small>
            </div>
            <div className="module-stat">
              <label>Memory</label>
              <strong>{node.memory_mb != null ? `${node.memory_mb.toFixed(1)}M` : '—'}</strong>
              <small>
                {node.memory_limit_mb ? `of ${node.memory_limit_mb.toFixed(0)} MiB` : 'docker cgroup'}
              </small>
            </div>
            <div className="module-stat">
              <label>Latency</label>
              <strong>{node.last_latency_ms.toFixed(1)} ms</strong>
              <small>{node.consecutive_failures} missed checks</small>
            </div>
          </div>

          {node.memory_pct != null && (
            <ProgressBar
              label="Memory utilization"
              value={node.memory_pct}
              valueText={`${node.memory_pct.toFixed(1)}%`}
              tone={node.memory_pct > 85 ? 'red' : node.memory_pct > 70 ? 'amber' : 'violet'}
            />
          )}

          {canKill && (
            <div style={{ display: 'grid', gap: 8 }}>
              {!confirmKill ? (
                <button
                  type="button"
                  className="secondary-btn"
                  style={{ borderColor: 'var(--red)', color: 'var(--red)' }}
                  disabled={isSim || killing}
                  onClick={() => setConfirmKill(true)}
                >
                  Kill {node.name}
                </button>
              ) : (
                <div className="confirm-strip">
                  <div>
                    <strong>Confirm stopping {node.name}?</strong>
                    <div className="small muted">Controller self-healing will detect and replace/restart it.</div>
                  </div>
                  <div style={{ display: 'flex', gap: 6 }}>
                    <button
                      type="button"
                      className="primary-btn"
                      disabled={killing}
                      onClick={() => void handleKill()}
                    >
                      {killing ? 'Stopping...' : 'Confirm'}
                    </button>
                    <button
                      type="button"
                      className="secondary-btn"
                      disabled={killing}
                      onClick={() => setConfirmKill(false)}
                    >
                      Cancel
                    </button>
                  </div>
                </div>
              )}
            </div>
          )}

          <div className="divider" />
          <strong style={{ fontSize: 11 }}>Recent events for {node.name}</strong>
          <EventList
            events={nodeEvents}
            maxItems={8}
            emptyMessage={`No recent events recorded for ${node.name}.`}
          />
        </div>
      )}
    </Drawer>
  );
};
