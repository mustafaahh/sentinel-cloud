import React, { useCallback, useEffect, useMemo, useState } from 'react';
import type { AuthSession, ModuleDef, SentinelState } from '../types/sentinel.js';
import type {
  PlacementConfig,
  ScheduledJob,
  SchedulerSimulationResponse,
} from '../types/p37_p38.js';
import { ApiError } from '../lib/api.js';
import {
  createScheduledJob,
  deleteScheduledJob,
  fetchPlacementConfig,
  fetchScheduledJobs,
  simulateScheduler,
  updatePlacementConfig,
} from '../lib/p37_p38Api.js';
import { canAdmin, canOperate } from '../lib/auth.js';
import {
  SAMPLE_PLACEMENT_CONFIG,
  SAMPLE_SCHEDULED_JOBS,
  SAMPLE_SCHEDULER_SIM,
} from '../lib/p37_p38SampleData.js';
import {
  Badge,
  BarChart,
  ModuleStat,
  PageHero,
  Panel,
  ProgressBar,
  SidePanelStack,
} from '../components/ui/index.js';
import { Modal } from '../components/shell/Modal.js';

export interface SchedulerLabPageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

const DAYS = ['MON', 'TUE', 'WED', 'THU', 'FRI', 'SAT', 'SUN'] as const;
const SLOTS = ['00:00', '04:00', '08:00', '12:00', '16:00', '20:00'] as const;
const ALGOS: Array<{ id: 'fifo' | 'fair_share' | 'bin_packing'; label: string; placementMap: 'spread' | 'binpack' }> = [
  { id: 'fifo', label: 'FIFO Queue', placementMap: 'spread' },
  { id: 'fair_share', label: 'Fair Share', placementMap: 'spread' },
  { id: 'bin_packing', label: 'Bin Packing', placementMap: 'binpack' },
];

export const SchedulerLabPage: React.FC<SchedulerLabPageProps> = ({
  moduleDef,
  session,
  state,
  onNotify,
  onUnauthorized,
}) => {
  const isSim = state.connectionMode === 'simulation';
  const canOp = canOperate(session);
  const isAdmin = canAdmin(session);

  const [loading, setLoading] = useState(false);
  const [jobs, setJobs] = useState<ScheduledJob[]>(() => (isSim ? SAMPLE_SCHEDULED_JOBS : []));
  const [placement, setPlacement] = useState<PlacementConfig>(() =>
    isSim ? SAMPLE_PLACEMENT_CONFIG : { placement: 'spread', strategy: 'spread', max_nodes_per_zone: 4 }
  );
  const [simResults, setSimResults] = useState<
    Partial<Record<'fifo' | 'fair_share' | 'bin_packing', SchedulerSimulationResponse>>
  >(() => (isSim ? SAMPLE_SCHEDULER_SIM : {}));
  const [previewAlgo, setPreviewAlgo] = useState<'fifo' | 'fair_share' | 'bin_packing'>('bin_packing');
  const [simulating, setSimulating] = useState(false);
  const [applying, setApplying] = useState(false);

  const [modalOpen, setModalOpen] = useState(false);
  const [formName, setFormName] = useState('');
  const [formCpu, setFormCpu] = useState(1.5);
  const [formDay, setFormDay] = useState<string>('WED');
  const [formSlot, setFormSlot] = useState<string>('08:00');
  const [saving, setSaving] = useState(false);

  const loadAll = useCallback(
    async (showToast = false) => {
      if (isSim || !session.token) {
        setJobs(SAMPLE_SCHEDULED_JOBS);
        setPlacement(SAMPLE_PLACEMENT_CONFIG);
        setSimResults(SAMPLE_SCHEDULER_SIM);
        return;
      }
      setLoading(true);
      try {
        const [jobsRes, placeRes] = await Promise.all([
          fetchScheduledJobs(session.token),
          fetchPlacementConfig(session.token).catch(() => SAMPLE_PLACEMENT_CONFIG),
        ]);
        setJobs(jobsRes.jobs ?? []);
        setPlacement(placeRes);
        if (canOp) {
          const [r1, r2, r3] = await Promise.all([
            simulateScheduler(session.token, 'fifo').catch(() => undefined),
            simulateScheduler(session.token, 'fair_share').catch(() => undefined),
            simulateScheduler(session.token, 'bin_packing').catch(() => undefined),
          ]);
          setSimResults({ fifo: r1, fair_share: r2, bin_packing: r3 });
        }
        if (showToast) {
          onNotify('Scheduler refreshed', 'Recurring workload calendar and placement policy synced.', 'green');
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
        if (showToast) {
          onNotify('Scheduler load failed', err instanceof Error ? err.message : 'Error', 'red');
        }
      } finally {
        setLoading(false);
      }
    },
    [isSim, session.token, canOp, onNotify, onUnauthorized]
  );

  useEffect(() => {
    void loadAll(false);
  }, [loadAll]);

  const handleCreateSchedule = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!canOp || !formName.trim()) return;
    setSaving(true);
    try {
      if (isSim || !session.token) {
        const created: ScheduledJob = {
          id: `sched-sim-${Date.now().toString().slice(-4)}`,
          name: formName.trim(),
          cpu: formCpu,
          day: formDay,
          slot: formSlot,
        };
        setJobs((prev) => [...prev, created]);
        setModalOpen(false);
        setFormName('');
        onNotify('Schedule saved (Simulation)', `${created.name} added to ${created.day} ${created.slot}.`, 'violet');
        return;
      }
      const created = await createScheduledJob(session.token, {
        name: formName.trim(),
        cpu: formCpu,
        day: formDay,
        slot: formSlot,
      });
      setJobs((prev) => [...prev, created]);
      setModalOpen(false);
      setFormName('');
      onNotify('Schedule created', `${created.name} scheduled for ${created.day} ${created.slot} UTC.`, 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Schedule failed', err instanceof Error ? err.message : 'Validation error', 'red');
    } finally {
      setSaving(false);
    }
  };

  const handleDeleteSchedule = async (id: string) => {
    if (!canOp) return;
    if (isSim || !session.token) {
      setJobs((prev) => prev.filter((j) => j.id !== id));
      return;
    }
    try {
      await deleteScheduledJob(session.token, id);
      setJobs((prev) => prev.filter((j) => j.id !== id));
      onNotify('Schedule removed', `Deleted recurring job ${id}.`, 'amber');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Delete failed', err instanceof Error ? err.message : 'Error', 'red');
    }
  };

  const handleSimulateOne = async (algo: 'fifo' | 'fair_share' | 'bin_packing') => {
    setPreviewAlgo(algo);
    if (!canOp || isSim || !session.token) return;
    setSimulating(true);
    try {
      const res = await simulateScheduler(session.token, algo);
      setSimResults((prev) => ({ ...prev, [algo]: res }));
      onNotify('Simulation complete', `${algo}: ${res.utilisation_pct.toFixed(1)}% utilization, makespan ${res.makespan}s.`, 'violet');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Simulation failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setSimulating(false);
    }
  };

  const handleApplyPolicy = async (algo: 'fifo' | 'fair_share' | 'bin_packing') => {
    if (!isAdmin) return;
    const mapped = ALGOS.find((a) => a.id === algo)?.placementMap ?? 'spread';
    if (isSim || !session.token) {
      setPlacement((p) => ({ ...p, placement: mapped, strategy: mapped }));
      onNotify('Policy applied (Simulation)', `Simulated placement policy -> ${mapped}.`, 'green');
      return;
    }
    setApplying(true);
    try {
      const updated = await updatePlacementConfig(session.token, { strategy: mapped });
      setPlacement(updated);
      onNotify('Placement applied', `Active controller placement strategy set to '${updated.strategy}'.`, 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Apply failed', err instanceof Error ? err.message : 'Admin required', 'red');
    } finally {
      setApplying(false);
    }
  };

  const activeSim = simResults[previewAlgo];
  const zones = state.overview?.zones ?? [];
  const totalCpuPlanned = useMemo(() => jobs.reduce((acc, j) => acc + Number(j.cpu || 0), 0), [jobs]);
  const batchQueued = state.overview?.workloads?.batch_queued ?? 0;

  return (
    <div>
      <PageHero
        eyebrow="SENTINEL / MODULE 04 · INFRASTRUCTURE"
        title="Scheduler Lab"
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        onRefresh={() => void loadAll(true)}
        refreshing={loading}
        primaryLabel="New schedule"
        primaryHidden={!canOp}
        onPrimaryAction={() => setModalOpen(true)}
        badgeText={isSim ? 'SIMULATED' : undefined}
      />

      <div className="kpi-trio">
        <ModuleStat
          label="Scheduled tasks"
          value={jobs.length}
          detail={`${totalCpuPlanned.toFixed(1)} vCPU allocated weekly`}
        />
        <ModuleStat
          label="Queue depth"
          value={batchQueued}
          detail={`Active policy: ${placement.strategy}`}
        />
        <ModuleStat
          label="Placement efficiency"
          value={activeSim ? `${activeSim.utilisation_pct.toFixed(1)}%` : '—'}
          detail={activeSim ? `${activeSim.algorithm || previewAlgo} · makespan ${activeSim.makespan}s` : 'Operator role simulates live workloads'}
        />
      </div>

      <div className="workspace-grid">
        <div style={{ display: 'grid', gap: 14, alignContent: 'start' }}>
          <Panel
            title="Weekly Workload Calendar"
            subtitle="4-hour UTC windows · click any slot to schedule a recurring job"
            badge={`${jobs.length} RECURRING`}
          >
            <div className="calendar-wrap">
              <div className="calendar-grid">
                <div className="cal-head-cell">UTC</div>
                {DAYS.map((d) => (
                  <div className="cal-head-cell" key={d}>{d}</div>
                ))}
                {SLOTS.map((slot) => (
                  <React.Fragment key={slot}>
                    <div className="cal-time-cell">{slot}</div>
                    {DAYS.map((day) => {
                      const slotJobs = jobs.filter((j) => j.day === day && j.slot === slot);
                      return (
                        <div
                          className="cal-cell"
                          key={`${day}-${slot}`}
                          onClick={() => {
                            if (!canOp) return;
                            setFormDay(day);
                            setFormSlot(slot);
                            setModalOpen(true);
                          }}
                        >
                          {slotJobs.map((sj) => (
                            <div
                              className="cal-event"
                              key={sj.id}
                              onClick={(e) => e.stopPropagation()}
                              title={`${sj.name} (${sj.cpu} vCPU)`}
                            >
                              <span style={{ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                                <b>{sj.name}</b> <span className="mono muted">{sj.cpu}c</span>
                              </span>
                              {canOp && (
                                <button
                                  type="button"
                                  className="cal-event-del"
                                  aria-label={`Remove ${sj.name}`}
                                  onClick={() => void handleDeleteSchedule(sj.id)}
                                >
                                  ×
                                </button>
                              )}
                            </div>
                          ))}
                        </div>
                      );
                    })}
                  </React.Fragment>
                ))}
              </div>
            </div>
          </Panel>

          <Panel
            title={`Simulation Preview · ${previewAlgo.toUpperCase()}`}
            subtitle="Algorithm utilization comparison & simulated schedule from POST /api/scheduler/simulate"
            badge={activeSim ? `AVG WAIT ${activeSim.average_wait.toFixed(1)}s` : 'PREVIEW'}
          >
            {activeSim && activeSim.schedule.length > 0 ? (
              <div style={{ display: 'grid', gap: 12 }}>
                <BarChart
                  ariaLabel="Simulated utilization by algorithm"
                  data={ALGOS.map((a) => ({
                    label: a.id,
                    value: Number(simResults[a.id]?.utilisation_pct ?? 0),
                    color: a.id === previewAlgo ? 'var(--violet)' : 'var(--cyan)',
                  }))}
                />
                <div className="table-wrap">
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Job</th>
                        <th>Machine</th>
                        <th>Window</th>
                        <th>Duration</th>
                      </tr>
                    </thead>
                    <tbody>
                      {activeSim.schedule.slice(0, 8).map((s, idx) => (
                        <tr key={`${s.job}-${idx}`}>
                          <td className="mono">{s.job}</td>
                          <td className="mono">{s.machine}</td>
                          <td className="mono">{s.start}s → {s.end}s</td>
                          <td className="mono">{(s.end - s.start).toFixed(1)}s</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            ) : (
              <div className="empty-note">
                {canOp ? 'Select Preview on an algorithm card to inspect simulated placements.' : 'Live simulation requires Operator or Admin permissions.'}
              </div>
            )}
          </Panel>
        </div>

        <SidePanelStack>
          <Panel
            title="Placement Pressure"
            subtitle={`Active strategy: ${placement.strategy} (max ${placement.max_nodes_per_zone}/zone)`}
            badge={placement.strategy.toUpperCase()}
          >
            <div style={{ display: 'grid', gap: 10 }}>
              {zones.map((z) => (
                <ProgressBar
                  key={z.zone}
                  label={`${z.zone} (${z.healthy}/${z.total} nodes)`}
                  value={z.healthy}
                  max={Math.max(1, placement.max_nodes_per_zone)}
                  valueText={`${z.avg_latency_ms.toFixed(1)} ms`}
                  tone={z.healthy >= placement.max_nodes_per_zone ? 'amber' : 'violet'}
                />
              ))}
              {zones.length === 0 && (
                <ProgressBar label="Weekly CPU pressure" value={totalCpuPlanned} max={24} valueText={`${totalCpuPlanned.toFixed(1)} / 24 vCPU`} />
              )}
            </div>
          </Panel>

          <Panel
            title="Policy Recommendations"
            subtitle="Compare FIFO, Fair Share, and Bin Packing"
            badge={isAdmin ? 'ADMIN APPLY' : 'READ-ONLY'}
          >
            <div style={{ display: 'grid', gap: 10 }}>
              {ALGOS.map((a) => {
                const res = simResults[a.id];
                const isSelected = previewAlgo === a.id;
                const isActivePolicy = placement.strategy === a.placementMap && (a.id === 'bin_packing' || placement.strategy === 'spread');
                return (
                  <div
                    key={a.id}
                    style={{
                      border: `1px solid ${isSelected ? 'var(--violet)' : 'var(--line)'}`,
                      borderRadius: 10,
                      padding: 10,
                      background: 'var(--surface2)',
                      display: 'grid',
                      gap: 6,
                    }}
                  >
                    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 6 }}>
                      <strong style={{ fontSize: 12 }}>{a.label}</strong>
                      <Badge tone={isActivePolicy ? 'ok' : 'info'}>
                        {res ? `${res.utilisation_pct.toFixed(1)}% util` : a.placementMap}
                      </Badge>
                    </div>
                    <div className="small muted mono">
                      {res
                        ? `Makespan ${res.makespan}s · Avg wait ${res.average_wait.toFixed(1)}s`
                        : `Maps to placement '${a.placementMap}'`}
                    </div>
                    <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
                      <button
                        type="button"
                        className="secondary-btn"
                        style={{ padding: '4px 9px', fontSize: 11 }}
                        disabled={simulating || (!isSim && !canOp)}
                        title={!isSim && !canOp ? 'Operator or Admin role required to run live simulations' : 'Preview algorithm simulation'}
                        onClick={() => void handleSimulateOne(a.id)}
                      >
                        Preview
                      </button>
                      {isAdmin && (
                        <button
                          type="button"
                          className="primary-btn"
                          style={{ padding: '4px 9px', fontSize: 11 }}
                          disabled={applying}
                          onClick={() => void handleApplyPolicy(a.id)}
                        >
                          Apply ({a.placementMap})
                        </button>
                      )}
                    </div>
                  </div>
                );
              })}
            </div>
          </Panel>
        </SidePanelStack>
      </div>

      <Modal
        open={modalOpen}
        eyebrow="CONTROLLER · /data/scheduled_jobs.json"
        title="Schedule Recurring Workload"
        onClose={() => setModalOpen(false)}
      >
        <form onSubmit={(e) => void handleCreateSchedule(e)} style={{ display: 'grid', gap: 12 }}>
          <label className="form-field">
            <span>Workload Name</span>
            <input
              className="input-ctrl"
              value={formName}
              onChange={(e) => setFormName(e.target.value)}
              placeholder="nightly-rollup"
              required
            />
          </label>
          <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 10 }}>
            <label className="form-field">
              <span>Day</span>
              <select className="input-ctrl" value={formDay} onChange={(e) => setFormDay(e.target.value)}>
                {DAYS.map((d) => <option key={d} value={d}>{d}</option>)}
              </select>
            </label>
            <label className="form-field">
              <span>4h Slot (UTC)</span>
              <select className="input-ctrl" value={formSlot} onChange={(e) => setFormSlot(e.target.value)}>
                {SLOTS.map((s) => <option key={s} value={s}>{s}</option>)}
              </select>
            </label>
          </div>
          <label className="form-field">
            <span>CPU Cores (0.25–16)</span>
            <input
              type="number"
              step="0.25"
              min={0.25}
              max={16}
              className="input-ctrl mono"
              value={formCpu}
              onChange={(e) => setFormCpu(Math.max(0.25, Number(e.target.value) || 1))}
            />
          </label>
          <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
            <button type="button" className="secondary-btn" onClick={() => setModalOpen(false)}>Cancel</button>
            <button type="submit" className="primary-btn" disabled={saving}>
              {saving ? 'Saving...' : 'Add to calendar'}
            </button>
          </div>
        </form>
      </Modal>
    </div>
  );
};
