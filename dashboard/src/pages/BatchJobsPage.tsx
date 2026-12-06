import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { AuthSession, FsFileSummary, ModuleDef, SentinelState } from '../types/sentinel.js';
import type {
  BatchJobRecord,
  BatchJobTimelineResponse,
  BatchWorkerRecord,
} from '../types/p37_p38.js';
import { ApiError, fetchFsFiles, killNode } from '../lib/api.js';
import {
  cancelBatchJob,
  createBatchJob,
  fetchBatchJobs,
  fetchBatchTimeline,
  fetchBatchWorkers,
  retryBatchJob,
} from '../lib/p37_p38Api.js';
import { canOperate } from '../lib/auth.js';
import {
  SAMPLE_BATCH_JOBS,
  SAMPLE_BATCH_TIMELINE,
  SAMPLE_BATCH_WORKERS,
} from '../lib/p37_p38SampleData.js';
import {
  Badge,
  ModuleStat,
  PageHero,
  Panel,
  ProgressBar,
  SidePanelStack,
  Stepper,
} from '../components/ui/index.js';
import type { StepItem } from '../components/ui/Stepper.js';
import { Modal } from '../components/shell/Modal.js';
import { JobInspectDrawer, jobStateTone, normalizeTimeline } from '../components/jobs/JobInspectDrawer.js';

export interface BatchJobsPageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

const LANES: Array<{ key: string; title: string; match: (s: string) => boolean }> = [
  { key: 'running', title: 'Running', match: (s) => s === 'running' || s === 'reducing' },
  { key: 'queued', title: 'Queued', match: (s) => s === 'queued' || s === 'pending' },
  { key: 'failed', title: 'Failed', match: (s) => s === 'failed' || s === 'cancelled' },
  { key: 'completed', title: 'Completed', match: (s) => s === 'completed' || s === 'done' },
];

function buildJobSteps(
  job: BatchJobRecord | null,
  timeline: BatchJobTimelineResponse | null
): StepItem[] {
  if (!job) {
    return [
      { label: 'Split Input', status: 'pending' },
      { label: 'Map Tasks', status: 'pending' },
      { label: 'Shuffle & Partition', status: 'pending' },
      { label: 'Reduce Stage', status: 'pending' },
      { label: 'Commit Output', status: 'pending' },
    ];
  }
  const st = String(job.state || '').toLowerCase();
  const items = timeline?.timeline ?? [];
  const maps = items.filter((t) => t.phase === 'map');
  const reduces = items.filter((t) => t.phase === 'reduce');
  const mapDone = job.map_completed ?? maps.filter((m) => m.state === 'completed').length;
  const mapTotal = Math.max(job.map_total ?? maps.length, 0);
  const redDone = job.reduce_completed ?? reduces.filter((r) => r.state === 'completed').length;
  const redTotal = Math.max(job.reduce_total ?? reduces.length, 0);

  const isCompleted = st === 'completed';
  const isRunning = st === 'running' || st === 'reducing';
  const mapFinished = isCompleted || (mapTotal > 0 && mapDone >= mapTotal);
  const redFinished = isCompleted || (redTotal > 0 && redDone >= redTotal);

  return [
    { label: 'Split Input', caption: job.input, status: st === 'queued' ? 'active' : 'done' },
    {
      label: 'Map Tasks',
      caption: `${mapDone}/${mapTotal || '—'} done`,
      status: mapFinished ? 'done' : isRunning ? 'active' : 'pending',
    },
    {
      label: 'Shuffle & Partition',
      caption: `${job.reducers} partitions`,
      status: redDone > 0 || isCompleted ? 'done' : mapFinished ? 'active' : 'pending',
    },
    {
      label: 'Reduce Stage',
      caption: `${redDone}/${redTotal || job.reducers} reducers`,
      status: redFinished ? 'done' : mapFinished && isRunning ? 'active' : 'pending',
    },
    {
      label: 'Commit Output',
      caption: isCompleted ? 'Ready' : st === 'failed' ? 'Aborted' : 'Pending',
      status: isCompleted ? 'done' : 'pending',
    },
  ];
}

export const BatchJobsPage: React.FC<BatchJobsPageProps> = ({
  moduleDef,
  session,
  state,
  onNotify,
  onUnauthorized,
}) => {
  const isSim = state.connectionMode === 'simulation';
  const canOp = canOperate(session);

  const [loading, setLoading] = useState(false);
  const [hasLive, setHasLive] = useState(false);
  const [jobs, setJobs] = useState<BatchJobRecord[]>(() => (isSim ? SAMPLE_BATCH_JOBS : []));
  const [workers, setWorkers] = useState<BatchWorkerRecord[]>(() => (isSim ? SAMPLE_BATCH_WORKERS : []));
  const [selectedJobId, setSelectedJobId] = useState<string>(() => (isSim ? SAMPLE_BATCH_JOBS[0].job_id : ''));
  const [timeline, setTimeline] = useState<BatchJobTimelineResponse | null>(() => (isSim ? SAMPLE_BATCH_TIMELINE : null));
  const [inspectJob, setInspectJob] = useState<BatchJobRecord | null>(null);
  const [fsFiles, setFsFiles] = useState<FsFileSummary[]>([]);

  const [submitOpen, setSubmitOpen] = useState(false);
  const [jobType, setJobType] = useState('wordcount');
  const [inputFile, setInputFile] = useState('readme.txt');
  const [reducers, setReducers] = useState(2);
  const [submitting, setSubmitting] = useState(false);

  const [killConfirmWorker, setKillConfirmWorker] = useState<string | null>(null);
  const selectedJobIdRef = useRef(selectedJobId);
  selectedJobIdRef.current = selectedJobId;

  const loadAll = useCallback(
    async (showToast = false, quiet = false) => {
      if (isSim || !session.token) {
        setJobs(SAMPLE_BATCH_JOBS);
        setWorkers(SAMPLE_BATCH_WORKERS);
        setSelectedJobId((prev) => prev || SAMPLE_BATCH_JOBS[0].job_id);
        setTimeline(SAMPLE_BATCH_TIMELINE);
        return;
      }
      if (!quiet) setLoading(true);
      try {
        const [jobsRes, workersRes, filesRes] = await Promise.all([
          fetchBatchJobs(session.token),
          fetchBatchWorkers(session.token).catch(() => ({ workers: [], alive_count: 0, dead_count: 0 })),
          fetchFsFiles(session.token).catch(() => ({ files: [], count: 0 })),
        ]);
        const list = jobsRes.jobs ?? [];
        setJobs(list);
        setWorkers(workersRes.workers ?? []);
        setFsFiles(filesRes.files ?? []);
        if (filesRes.files?.length) {
          setInputFile((prev) => prev || filesRes.files[0].name);
        }
        setHasLive(true);
        const curSel = selectedJobIdRef.current;
        const targetId = list.some((j) => j.job_id === curSel)
          ? curSel
          : list[0]?.job_id || '';
        setSelectedJobId(targetId);
        if (targetId) {
          const tl = await fetchBatchTimeline(session.token, targetId).catch(() => null);
          setTimeline(tl);
        } else {
          setTimeline(null);
        }
        if (showToast) {
          onNotify('Batch queue refreshed', `Loaded ${list.length} jobs from Batch Master.`, 'green');
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) {
          onUnauthorized();
          return;
        }
        if (showToast) {
          onNotify('Batch load failed', err instanceof Error ? err.message : 'Unable to reach Batch Master', 'red');
        }
      } finally {
        if (!quiet) setLoading(false);
      }
    },
    [isSim, session.token, onNotify, onUnauthorized]
  );

  useEffect(() => {
    void loadAll(false);
    if (isSim || !session.token) return undefined;
    const timer = setInterval(() => void loadAll(false, true), 4000);
    return () => clearInterval(timer);
  }, [loadAll, isSim, session.token]);

  useEffect(() => {
    if (!selectedJobId) return;
    if (isSim || !session.token) {
      setTimeline({ ...SAMPLE_BATCH_TIMELINE, job_id: selectedJobId });
      return;
    }
    void fetchBatchTimeline(session.token, selectedJobId).then(setTimeline).catch(() => {});
  }, [selectedJobId, isSim, session.token]);

  const selectedJob = useMemo(
    () => jobs.find((j) => j.job_id === selectedJobId) || jobs[0] || null,
    [jobs, selectedJobId]
  );

  const runningCount = jobs.filter((j) => {
    const s = String(j.state).toLowerCase();
    return s === 'running' || s === 'reducing';
  }).length;
  const queuedCount = jobs.filter((j) => String(j.state).toLowerCase() === 'queued').length;
  const completedCount = jobs.filter((j) => String(j.state).toLowerCase() === 'completed').length;
  const failedCount = jobs.filter((j) => String(j.state).toLowerCase() === 'failed').length;
  const finishedTotal = completedCount + failedCount;
  const successRate = finishedTotal > 0 ? ((completedCount / finishedTotal) * 100).toFixed(1) : '100.0';

  const handleSubmitJob = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!canOp || !inputFile.trim()) return;
    setSubmitting(true);
    try {
      if (isSim || !session.token) {
        const simJob: BatchJobRecord = {
          job_id: `job-sim-${Date.now().toString().slice(-4)}`,
          type: jobType,
          input: inputFile.trim(),
          reducers,
          state: 'queued',
          map_total: 2,
          map_completed: 0,
          reduce_total: reducers,
        };
        setJobs((prev) => [simJob, ...prev]);
        setSelectedJobId(simJob.job_id);
        setSubmitOpen(false);
        onNotify('Job queued (Simulation)', `${simJob.job_id} queued for execution.`, 'violet');
        return;
      }
      const created = await createBatchJob(session.token, {
        type: jobType,
        input: inputFile.trim(),
        reducers,
      });
      setSelectedJobId(created.job_id);
      setSubmitOpen(false);
      onNotify('Job submitted', `${created.job_id} (${created.type}) queued on Batch Master.`, 'green');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Submit failed', err instanceof Error ? err.message : 'Unable to submit batch job', 'red');
    } finally {
      setSubmitting(false);
    }
  };

  const handleRetry = async (jobId: string) => {
    if (!canOp) return;
    if (isSim || !session.token) {
      onNotify('Retry queued (Simulation)', `Retrying ${jobId} in simulation mode.`, 'amber');
      return;
    }
    try {
      await retryBatchJob(session.token, jobId);
      onNotify('Job retried', `${jobId} re-queued on Batch Master.`, 'green');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Retry failed', err instanceof Error ? err.message : 'Retry error', 'red');
    }
  };

  const handleCancel = async (jobId: string) => {
    if (!canOp) return;
    if (isSim || !session.token) {
      setJobs((prev) => prev.map((j) => (j.job_id === jobId ? { ...j, state: 'cancelled' } : j)));
      onNotify('Job cancelled (Simulation)', `${jobId} marked cancelled.`, 'amber');
      return;
    }
    try {
      await cancelBatchJob(session.token, jobId);
      onNotify('Job cancelled', `Cancelled ${jobId}.`, 'amber');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Cancel failed', err instanceof Error ? err.message : 'Cancel error', 'red');
    }
  };

  const handleKillWorker = async (workerName: string) => {
    if (!canOp) return;
    if (isSim || !session.token) {
      setWorkers((prev) => prev.map((w) => (w.worker === workerName ? { ...w, state: 'failed' } : w)));
      setKillConfirmWorker(null);
      onNotify('Worker stopped (Simulation)', `Simulated stop of ${workerName}.`, 'amber');
      return;
    }
    try {
      await killNode(session.token, workerName);
      setKillConfirmWorker(null);
      onNotify('Worker stopped', `${workerName} killed; Batch Master will reassign tasks.`, 'amber');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Kill worker failed', err instanceof Error ? err.message : 'Error', 'red');
    }
  };

  const { items: timelineItems, maxEnd } = useMemo(
    () => normalizeTimeline(timeline),
    [timeline]
  );
  const workerNames = Array.from(
    new Set([
      ...workers.map((w) => w.worker),
      ...timelineItems.map((t) => t.worker).filter(Boolean),
    ])
  ).sort();

  const aliveWorkers = workers.filter((w) => w.state === 'healthy' || w.state === 'alive').length;

  return (
    <div>
      <PageHero
        eyebrow="SENTINEL / MODULE 03 · INFRASTRUCTURE"
        title="Batch Job Orchestration"
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        onRefresh={() => void loadAll(true)}
        refreshing={loading}
        primaryLabel="Submit job"
        primaryHidden={!canOp}
        onPrimaryAction={() => setSubmitOpen(true)}
        badgeText={isSim ? 'SIMULATED' : undefined}
      />

      <div className="kpi-trio">
        <ModuleStat
          label="Jobs today"
          value={!isSim && !hasLive ? '—' : jobs.length}
          detail={`${completedCount} completed · ${failedCount} failed`}
        />
        <ModuleStat
          label="Running"
          value={!isSim && !hasLive ? '—' : runningCount}
          detail={`${queuedCount} queued`}
        />
        <ModuleStat
          label="Success rate"
          value={!isSim && !hasLive ? '—' : `${successRate}%`}
          detail={finishedTotal > 0 ? `${completedCount}/${finishedTotal} terminal jobs` : 'No failed jobs'}
        />
      </div>

      {/* 4-lane Execution Board */}
      <Panel
        title="Execution Board"
        subtitle="Click a card to inspect dependency chain and worker Gantt"
        badge={`${jobs.length} JOBS`}
      >
        <div className="job-board">
          {LANES.map((lane) => {
            const laneJobs = jobs.filter((j) => lane.match(String(j.state || '').toLowerCase()));
            return (
              <div className="job-lane" key={lane.key}>
                <div className="job-lane-head">
                  <strong style={{ fontSize: 12 }}>{lane.title}</strong>
                  <span className="tag">{laneJobs.length}</span>
                </div>
                {laneJobs.length === 0 ? (
                  <div className="small muted" style={{ padding: '12px 4px' }}>No {lane.title.toLowerCase()} jobs</div>
                ) : (
                  laneJobs.map((j) => {
                    const st = String(j.state).toLowerCase();
                    const isSel = selectedJob?.job_id === j.job_id;
                    return (
                      <div
                        key={j.job_id}
                        className={`job-card ${isSel ? 'selected' : ''}`}
                        onClick={() => setSelectedJobId(j.job_id)}
                      >
                        <div className="job-card-head">
                          <strong className="mono" style={{ fontSize: 11 }}>{j.job_id}</strong>
                          <Badge tone={jobStateTone(j.state)}>{j.state}</Badge>
                        </div>
                        <div className="small">
                          <b>{j.type}</b> · <span className="mono">{j.input}</span>
                        </div>
                        <div className="small muted mono">
                          Maps {j.map_completed ?? 0}/{j.map_total ?? '?'} · Reducers {j.reducers} · Loc {Number(j.locality_hit_pct ?? 0).toFixed(0)}%
                        </div>
                        <div className="job-card-actions" onClick={(e) => e.stopPropagation()}>
                          <button
                            type="button"
                            className="secondary-btn"
                            style={{ padding: '4px 8px', fontSize: 10 }}
                            onClick={() => setInspectJob(j)}
                          >
                            Inspect
                          </button>
                          {canOp && (st === 'running' || st === 'queued') && (
                            <button
                              type="button"
                              className="secondary-btn"
                              style={{ padding: '4px 8px', fontSize: 10 }}
                              onClick={() => void handleCancel(j.job_id)}
                            >
                              Cancel
                            </button>
                          )}
                          {canOp && (st === 'failed' || st === 'cancelled') && (
                            <button
                              type="button"
                              className="primary-btn"
                              style={{ padding: '4px 8px', fontSize: 10 }}
                              onClick={() => void handleRetry(j.job_id)}
                            >
                              Retry
                            </button>
                          )}
                        </div>
                      </div>
                    );
                  })
                )}
              </div>
            );
          })}
        </div>
      </Panel>

      <div className="workspace-grid" style={{ marginTop: 14 }}>
        <div style={{ display: 'grid', gap: 14, alignContent: 'start' }}>
          <Panel
            title="Dependency Chain Stepper"
            subtitle={selectedJob ? `Pipeline stages for ${selectedJob.job_id} (${selectedJob.type})` : 'Select a job card'}
            badge={selectedJob ? selectedJob.state.toUpperCase() : 'NONE'}
          >
            <Stepper steps={buildJobSteps(selectedJob, timeline)} />
          </Panel>

          <Panel
            title="Live Worker Gantt"
            subtitle={selectedJob ? `Task execution timeline per worker for ${selectedJob.job_id}` : 'Worker lanes'}
            badge={`${aliveWorkers}/${workers.length} HEALTHY`}
          >
            {killConfirmWorker && (
              <div className="confirm-strip" style={{ marginBottom: 10 }}>
                <div>
                  <strong>Kill {killConfirmWorker}?</strong>
                  <div className="small muted">Running tasks on {killConfirmWorker} will time out and reassign.</div>
                </div>
                <div style={{ display: 'flex', gap: 6 }}>
                  <button type="button" className="primary-btn" onClick={() => void handleKillWorker(killConfirmWorker)}>
                    Confirm Kill
                  </button>
                  <button type="button" className="secondary-btn" onClick={() => setKillConfirmWorker(null)}>
                    Dismiss
                  </button>
                </div>
              </div>
            )}

            <div className="gantt-list">
              {workerNames.map((wName) => {
                const wInfo = workers.find((w) => w.worker === wName);
                const wTasks = timelineItems.filter((t) => t.worker === wName);
                const wState = String(wInfo?.state || 'healthy').toLowerCase();
                return (
                  <div className="gantt-row" key={wName}>
                    <div>
                      <div className="mono" style={{ fontWeight: 600, fontSize: 12 }}>{wName}</div>
                      <div className="small muted">
                        {wInfo?.zone || 'cluster'} · <Badge tone={wState === 'healthy' || wState === 'alive' ? 'ok' : 'bad'}>{wState}</Badge>
                      </div>
                    </div>
                    <div className="gantt-track" title={`Timeline 0s–${maxEnd.toFixed(1)}s`}>
                      {wTasks.map((t, idx) => {
                        const leftPct = Math.max(0, Math.min(96, (t.relStart / maxEnd) * 100));
                        const widthPct = Math.max(6, Math.min(100 - leftPct, ((t.relEnd - t.relStart) / maxEnd) * 100));
                        return (
                          <div
                            key={`${t.task_id}-${t.phase}-${t.relStart}-${idx}`}
                            className={`gantt-bar ${t.phase === 'reduce' ? 'reduce' : ''} ${t.state === 'failed' ? 'failed' : ''}`}
                            style={{ left: `${leftPct}%`, width: `${widthPct}%` }}
                            title={`${t.task_id} (${t.phase}): ${t.relStart.toFixed(1)}s → ${t.relEnd.toFixed(1)}s [${t.state}]`}
                          >
                            {t.task_id}
                          </div>
                        );
                      })}
                    </div>
                    <div>
                      {canOp && (
                        <button
                          type="button"
                          className="secondary-btn"
                          style={{ padding: '4px 8px', fontSize: 10 }}
                          onClick={() => setKillConfirmWorker(wName)}
                        >
                          Kill worker
                        </button>
                      )}
                    </div>
                  </div>
                );
              })}
              {workerNames.length === 0 && <div className="empty-note">No batch workers registered yet.</div>}
            </div>
          </Panel>
        </div>

        <SidePanelStack>
          <Panel title="Cluster Worker Health" subtitle="Batch compute nodes" badge={`${workers.length} NODES`}>
            <div style={{ display: 'grid', gap: 10 }}>
              {workers.map((w) => (
                <div key={w.worker} style={{ display: 'grid', gap: 4 }}>
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                    <strong className="mono" style={{ fontSize: 12 }}>{w.worker}</strong>
                    <Badge tone={w.state === 'healthy' || w.state === 'alive' ? 'ok' : 'bad'}>{w.state}</Badge>
                  </div>
                  <div className="small muted mono">
                    Active {w.running_tasks ?? 0} · Done {w.tasks_completed ?? 0} · Failed {w.tasks_failed ?? 0}
                  </div>
                </div>
              ))}
              {workers.length === 0 && <div className="empty-note">Waiting for worker heartbeats...</div>}
            </div>
          </Panel>

          <Panel title="Selected Job Locality" subtitle="Map data locality & reducers">
            {selectedJob ? (
              <div style={{ display: 'grid', gap: 10 }}>
                <ProgressBar
                  label="Data Locality Hit Rate"
                  value={Number(selectedJob.locality_hit_pct ?? 0)}
                  tone="green"
                />
                <ProgressBar
                  label="Map Tasks Completed"
                  value={Number(selectedJob.map_completed ?? 0)}
                  max={Math.max(1, Number(selectedJob.map_total ?? 1))}
                  valueText={`${selectedJob.map_completed ?? 0}/${selectedJob.map_total ?? 0}`}
                  tone="violet"
                />
              </div>
            ) : (
              <div className="empty-note">Select a job card to inspect metrics.</div>
            )}
          </Panel>
        </SidePanelStack>
      </div>

      <Modal
        open={submitOpen}
        eyebrow="BATCH MASTER · SENTINEL FS"
        title="Submit Batch MapReduce Job"
        onClose={() => setSubmitOpen(false)}
      >
        <form onSubmit={(e) => void handleSubmitJob(e)} style={{ display: 'grid', gap: 12 }}>
          <label className="form-field">
            <span>Job Type</span>
            <select className="input-ctrl" value={jobType} onChange={(e) => setJobType(e.target.value)}>
              <option value="wordcount">wordcount</option>
              <option value="invertedindex">invertedindex</option>
              <option value="loganalysis">loganalysis</option>
            </select>
          </label>
          <label className="form-field">
            <span>Input File (Sentinel FS path)</span>
            <input
              className="input-ctrl mono"
              value={inputFile}
              list="fs-input-files"
              onChange={(e) => setInputFile(e.target.value)}
              placeholder="readme.txt"
              required
            />
            <datalist id="fs-input-files">
              {fsFiles.map((f) => (
                <option key={f.name} value={f.name} />
              ))}
            </datalist>
          </label>
          <label className="form-field">
            <span>Reducers (1–8)</span>
            <input
              type="number"
              className="input-ctrl mono"
              min={1}
              max={8}
              value={reducers}
              onChange={(e) => setReducers(Math.max(1, Math.min(8, Number(e.target.value) || 2)))}
            />
          </label>
          <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8, marginTop: 4 }}>
            <button type="button" className="secondary-btn" onClick={() => setSubmitOpen(false)}>
              Cancel
            </button>
            <button type="submit" className="primary-btn" disabled={submitting}>
              {submitting ? 'Submitting...' : 'Submit job'}
            </button>
          </div>
        </form>
      </Modal>

      <JobInspectDrawer
        job={inspectJob}
        session={session}
        connectionMode={state.connectionMode}
        onClose={() => setInspectJob(null)}
        onRetry={handleRetry}
        onCancel={handleCancel}
        onUnauthorized={onUnauthorized}
      />
    </div>
  );
};
