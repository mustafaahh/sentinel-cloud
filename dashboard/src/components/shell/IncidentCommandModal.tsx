import React, { useEffect, useState } from 'react';
import type {
  ActiveFault,
  AuthSession,
  ConnectionMode,
  OverviewData,
  SentinelEvent,
} from '../../types/sentinel.js';
import {
  ApiError,
  fetchChaosActive,
  resetDemo,
  triggerChaosAction,
} from '../../lib/api.js';
import { canAdmin, canTriggerChaos } from '../../lib/auth.js';
import { Badge } from '../ui/index.js';
import { Modal } from './Modal.js';

export interface IncidentCommandModalProps {
  open: boolean;
  onClose: () => void;
  session: AuthSession;
  connectionMode: ConnectionMode;
  overview: OverviewData | null;
  criticalIncidents: SentinelEvent[];
  onDiagnoseAi: () => void;
  onAfterAction: () => Promise<void>;
  onResetLocal: () => void;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

interface ChaosControlDef {
  id: string;
  label: string;
  action: string;
  payload?: Record<string, unknown>;
  destructive?: boolean;
  tone?: 'danger' | 'warn' | 'safe';
  confirmText?: string;
}

const CHAOS_BUTTONS: ChaosControlDef[] = [
  { id: 'kill_api', label: 'Kill API', action: 'kill_api', destructive: true, tone: 'danger', confirmText: 'Stop one healthy API container to trigger self-healing?' },
  { id: 'kill_storage', label: 'Kill storage', action: 'kill_storage', destructive: true, tone: 'danger', confirmText: 'Stop one healthy storage node?' },
  { id: 'spike', label: 'Spike', action: 'spike', payload: { rps: 200, duration_s: 15 }, tone: 'warn' },
  { id: 'delay', label: 'Delay', action: 'delay', payload: { delay_ms: 250, duration_s: 15 }, tone: 'warn' },
  { id: 'drop', label: 'Drop', action: 'drop', payload: { pct: 25, duration_s: 15 }, tone: 'warn' },
  { id: 'cpu_stress', label: 'CPU stress', action: 'cpu_stress', payload: { duration_s: 15 }, tone: 'warn' },
  {
    id: 'partition_storage',
    label: 'Partition',
    action: 'partition_storage',
    payload: { groups: [['storage-1', 'storage-2'], ['storage-3']], duration_s: 30 },
    destructive: true,
    tone: 'danger',
    confirmText: 'Partition storage-3 from storage-1 and storage-2 for 30s?',
  },
  { id: 'heal_partition', label: 'Heal', action: 'heal_partition', tone: 'safe' },
  { id: 'kill_chunk', label: 'Fail chunk', action: 'kill_chunk', destructive: true, tone: 'danger', confirmText: 'Stop one chunk server to trigger FS under-replication?' },
  { id: 'attack_wave', label: 'Attack wave', action: 'attack_wave', payload: { count: 16 }, destructive: true, tone: 'danger', confirmText: 'Launch a 16-probe multi-vector attack wave against gateway defenses?' },
  { id: 'recover_all', label: 'Recover all', action: 'recover_all', tone: 'safe' },
];

interface ScenarioDef {
  id: string;
  name: string;
  desc: string;
  steps: Array<{ action: string; payload?: Record<string, unknown> }>;
}

const SCENARIOS: ScenarioDef[] = [
  {
    id: 'api_outage',
    name: 'API Outage & Auto-Replace',
    desc: 'Kills one API node and adds latency to trigger replacement & SLA alerting.',
    steps: [{ action: 'kill_api' }, { action: 'delay', payload: { delay_ms: 200, duration_s: 15 } }],
  },
  {
    id: 'split_brain',
    name: 'Storage Split-Brain Partition',
    desc: 'Splits storage-3 from [storage-1, storage-2] for 30s.',
    steps: [{ action: 'partition_storage', payload: { groups: [['storage-1', 'storage-2'], ['storage-3']], duration_s: 30 } }],
  },
  {
    id: 'load_spike',
    name: 'Traffic Spike & CPU Saturation',
    desc: 'Runs a 220 rps spike + CPU stress for 15s to exercise autoscaling.',
    steps: [{ action: 'spike', payload: { rps: 220, duration_s: 15 } }, { action: 'cpu_stress', payload: { duration_s: 15 } }],
  },
  {
    id: 'chunk_degradation',
    name: 'Chunk Server Loss & Self-Repair',
    desc: 'Stops one chunk server to demonstrate FS repair and recovery.',
    steps: [{ action: 'kill_chunk' }],
  },
];

export const IncidentCommandModal: React.FC<IncidentCommandModalProps> = ({
  open,
  onClose,
  session,
  connectionMode,
  overview,
  criticalIncidents,
  onDiagnoseAi,
  onAfterAction,
  onResetLocal,
  onNotify,
  onUnauthorized,
}) => {
  const canAct = canTriggerChaos(session);
  const isAdmin = canAdmin(session);
  const isSim = connectionMode === 'simulation';

  const [activeFaults, setActiveFaults] = useState<ActiveFault[]>([]);
  const [selectedScenario, setSelectedScenario] = useState<string>(SCENARIOS[0].id);
  const [pendingConfirm, setPendingConfirm] = useState<{
    label: string;
    message: string;
    run: () => Promise<void>;
  } | null>(null);
  const [confirmReset, setConfirmReset] = useState(false);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (!open) {
      setPendingConfirm(null);
      setConfirmReset(false);
      return;
    }
    setActiveFaults(overview?.active_faults ?? []);
  }, [open, overview?.active_faults]);

  useEffect(() => {
    if (!open || isSim || !session.token) return undefined;
    let cancelled = false;

    const poll = async () => {
      try {
        const list = await fetchChaosActive(session.token);
        if (!cancelled) setActiveFaults(list);
      } catch {
        // Ignore transient poll error
      }
    };
    void poll();
    const apiTimer = setInterval(() => void poll(), 2000);
    const tickTimer = setInterval(() => {
      setActiveFaults((prev) =>
        prev
          .map((f) => ({
            ...f,
            seconds_remaining: Math.max(
              0,
              Number(((f.seconds_remaining ?? f.remaining_s ?? 0) - 1).toFixed(1))
            ),
          }))
          .filter((f) => (f.seconds_remaining ?? 0) > 0)
      );
    }, 1000);

    return () => {
      cancelled = true;
      clearInterval(apiTimer);
      clearInterval(tickTimer);
    };
  }, [open, isSim, session.token]);

  const executeAction = async (
    label: string,
    action: string,
    payload: Record<string, unknown> = {}
  ) => {
    if (!canAct || isSim || !session.token) return;
    setBusy(true);
    try {
      await triggerChaosAction(session.token, action, payload);
      onNotify('Chaos dispatched', `${label} executed on controller.`, action === 'recover_all' || action === 'heal_partition' ? 'green' : 'amber');
      const list = await fetchChaosActive(session.token).catch(() => []);
      setActiveFaults(list);
      await onAfterAction();
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify(
        'Action failed',
        err instanceof Error ? err.message : `Failed to run ${label}`,
        'red'
      );
    } finally {
      setBusy(false);
    }
  };

  const handleChaosClick = (btn: ChaosControlDef) => {
    if (!canAct) return;
    if (btn.destructive) {
      setPendingConfirm({
        label: btn.label,
        message: btn.confirmText || `Confirm destructive action: ${btn.label}?`,
        run: () => executeAction(btn.label, btn.action, btn.payload ?? {}),
      });
      return;
    }
    void executeAction(btn.label, btn.action, btn.payload ?? {});
  };

  const handleRunScenario = () => {
    const scenario = SCENARIOS.find((s) => s.id === selectedScenario);
    if (!scenario || !canAct) return;
    setPendingConfirm({
      label: scenario.name,
      message: `Run scenario "${scenario.name}"? ${scenario.desc}`,
      run: async () => {
        if (isSim || !session.token) return;
        setBusy(true);
        try {
          for (const st of scenario.steps) {
            await triggerChaosAction(session.token, st.action, st.payload ?? {});
          }
          onNotify('Scenario started', `${scenario.name} is now active.`, 'amber');
          const list = await fetchChaosActive(session.token).catch(() => []);
          setActiveFaults(list);
          await onAfterAction();
        } catch (err) {
          if (err instanceof ApiError && err.isUnauthorized) {
            onUnauthorized();
            return;
          }
          onNotify('Scenario error', err instanceof Error ? err.message : 'Failed to start scenario', 'red');
        } finally {
          setBusy(false);
        }
      },
    });
  };

  const handleResetDemo = () => {
    if (!isAdmin || busy) return;
    setConfirmReset(true);
  };

  const executeResetDemo = async () => {
    if (!isAdmin || busy) return;
    setConfirmReset(false);
    if (isSim || !session.token) {
      onResetLocal();
      onNotify('Demo reset', 'Demo reset. All systems healthy.', 'green');
      return;
    }
    setBusy(true);
    try {
      await resetDemo(session.token);
      onResetLocal();
      setActiveFaults([]);
      await onAfterAction();
      onNotify('Demo reset', 'Demo reset. All systems healthy.', 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Reset failed', err instanceof Error ? err.message : 'Demo reset failed', 'red');
    } finally {
      setBusy(false);
    }
  };

  const openIncidents = overview?.open_incidents ?? [];
  const timelineItems = criticalIncidents.length > 0 ? criticalIncidents : openIncidents;

  return (
    <Modal
      open={open}
      onClose={onClose}
      eyebrow="INCIDENT COMMAND"
      title={
        criticalIncidents.length > 0
          ? `${criticalIncidents.length} Critical Incident(s) Active`
          : 'Chaos & Incident Operations'
      }
    >
      {criticalIncidents.length > 0 && (
        <div className="incident-banner">
          <div className="status bad">SEV-1 · INCIDENT MODE ACTIVE</div>
          <h3>{criticalIncidents[0].type} · {criticalIncidents[0].node || 'cluster'}</h3>
          <p>{criticalIncidents[0].message}</p>
        </div>
      )}

      {!canAct ? (
        <div className="empty-note" style={{ border: '1px solid var(--line)', borderRadius: 8 }}>
          Operator or Admin role required to trigger chaos actions or reset the demo.
        </div>
      ) : (
        <>
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 8 }}>
            <strong style={{ fontSize: 11 }}>Fault injection controls</strong>
            {isSim && <span className="tag">OFFLINE SIMULATION</span>}
          </div>

          <div className="chaos-btn-grid">
            {CHAOS_BUTTONS.map((btn) => (
              <button
                key={btn.id}
                type="button"
                className={`secondary-btn chaos-btn ${btn.tone ? `tone-${btn.tone}` : ''}`}
                disabled={busy || isSim}
                onClick={() => handleChaosClick(btn)}
              >
                {btn.label}
              </button>
            ))}
          </div>

          {pendingConfirm && (
            <div className="confirm-strip" role="alert">
              <div>
                <strong>Confirm: {pendingConfirm.label}</strong>
                <div className="small muted">{pendingConfirm.message}</div>
              </div>
              <div style={{ display: 'flex', gap: 6, flexShrink: 0 }}>
                <button
                  type="button"
                  className="primary-btn"
                  disabled={busy}
                  onClick={() => {
                    const fn = pendingConfirm.run;
                    setPendingConfirm(null);
                    void fn();
                  }}
                >
                  Confirm
                </button>
                <button
                  type="button"
                  className="secondary-btn"
                  disabled={busy}
                  onClick={() => setPendingConfirm(null)}
                >
                  Cancel
                </button>
              </div>
            </div>
          )}

          <div className="divider" />
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 8 }}>
            <strong style={{ fontSize: 11 }}>Active faults ({activeFaults.length})</strong>
            <Badge tone={activeFaults.length > 0 ? 'warn' : 'ok'}>
              {activeFaults.length > 0 ? 'INJECTED' : 'CLEAN'}
            </Badge>
          </div>

          {activeFaults.length === 0 ? (
            <div className="small muted" style={{ padding: '6px 0 10px' }}>
              No timed chaos faults are currently active.
            </div>
          ) : (
            <div className="fault-list">
              {activeFaults.map((f, idx) => {
                const rem = Number(f.seconds_remaining ?? f.remaining_s ?? 0);
                return (
                  <div className="fault-row" key={f.id ?? `${f.action}-${idx}`}>
                    <div>
                      <strong className="mono" style={{ fontSize: 10 }}>{f.action}</strong>
                      <div className="small muted">
                        {f.node || (f.target_nodes && f.target_nodes.join(', ')) || 'cluster'}
                      </div>
                    </div>
                    <span className="tag mono">{rem.toFixed(0)}s left</span>
                  </div>
                );
              })}
            </div>
          )}

          <div className="divider" />
          <strong style={{ fontSize: 11, display: 'block', marginBottom: 8 }}>Scenario picker</strong>
          <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', alignItems: 'center' }}>
            <select
              className="field"
              aria-label="Scenario picker"
              style={{ flex: '1 1 220px' }}
              value={selectedScenario}
              onChange={(e) => setSelectedScenario(e.target.value)}
            >
              {SCENARIOS.map((s) => (
                <option key={s.id} value={s.id}>
                  {s.name}
                </option>
              ))}
            </select>
            <button
              type="button"
              className="primary-btn"
              disabled={busy || isSim}
              onClick={handleRunScenario}
            >
              Run scenario
            </button>
          </div>
        </>
      )}

      <div className="divider" />
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <strong style={{ fontSize: 11 }}>Incident timeline ({timelineItems.length})</strong>
        <button type="button" className="secondary-btn" style={{ padding: '5px 10px', fontSize: 10 }} onClick={onDiagnoseAi}>
          Ask AI to diagnose
        </button>
      </div>
      {timelineItems.length === 0 ? (
        <div className="small muted" style={{ paddingTop: 8 }}>
          No open incident events in the current window.
        </div>
      ) : (
        <div className="timeline">
          {timelineItems.slice(0, 6).map((evt) => (
            <div className="timeline-item" key={evt.id}>
              <strong>
                [{evt.severity.toUpperCase()}] {evt.type}
              </strong>
              <small>
                {new Date(evt.ts || evt.time || '').toLocaleTimeString()} ·{' '}
                {evt.node ? `${evt.node} · ` : ''}
                {evt.message}
              </small>
            </div>
          ))}
        </div>
      )}

      <div className="divider" />
      <div className="reset-demo-footer" data-testid="reset-demo-footer">
        <div className="reset-demo-footer-row">
          <div>
            <strong style={{ fontSize: 12 }}>Demo Presentation Reset</strong>
            <div className="small muted">
              {isAdmin
                ? 'Clear chaos & partitions, restore 3 API nodes, reset checker/votes/arena, and restart missing containers.'
                : 'Admin role required to reset the entire demo.'}
            </div>
          </div>
          <button
            type="button"
            className="primary-btn reset-demo-btn"
            disabled={!isAdmin || busy}
            onClick={handleResetDemo}
          >
            {busy ? 'Resetting...' : 'Reset Demo'}
          </button>
        </div>

        {confirmReset && (
          <div className="confirm-strip" role="alert" style={{ marginTop: 2 }}>
            <div>
              <strong>Confirm Demo Reset</strong>
              <div className="small muted">Are you sure you want to reset the entire demo?</div>
            </div>
            <div style={{ display: 'flex', gap: 6, flexShrink: 0 }}>
              <button
                type="button"
                className="primary-btn reset-demo-btn"
                style={{ padding: '7px 12px', fontSize: 11 }}
                disabled={busy}
                onClick={() => void executeResetDemo()}
              >
                Confirm
              </button>
              <button
                type="button"
                className="secondary-btn"
                disabled={busy}
                onClick={() => setConfirmReset(false)}
              >
                Cancel
              </button>
            </div>
          </div>
        )}
      </div>
    </Modal>
  );
};
