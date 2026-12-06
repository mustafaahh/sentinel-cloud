import React, { useEffect, useState } from 'react';
import type { AuthSession, ConnectionMode } from '../../types/sentinel.js';
import type {
  BatchJobRecord,
  BatchJobResultResponse,
  BatchJobTimelineResponse,
} from '../../types/p37_p38.js';
import { ApiError } from '../../lib/api.js';
import { fetchBatchJob, fetchBatchResult, fetchBatchTimeline } from '../../lib/p37_p38Api.js';
import { canOperate } from '../../lib/auth.js';
import { SAMPLE_BATCH_TIMELINE } from '../../lib/p37_p38SampleData.js';
import { Badge, ProgressBar } from '../ui/index.js';
import { Drawer } from '../shell/Drawer.js';

export interface JobInspectDrawerProps {
  job: BatchJobRecord | null;
  session: AuthSession;
  connectionMode: ConnectionMode;
  onClose: () => void;
  onRetry: (jobId: string) => Promise<void>;
  onCancel: (jobId: string) => Promise<void>;
  onUnauthorized: () => void;
}

export function jobStateTone(state: string): 'ok' | 'warn' | 'bad' | 'info' {
  const s = String(state || '').toLowerCase();
  if (s === 'completed' || s === 'done') return 'ok';
  if (s === 'failed' || s === 'cancelled') return 'bad';
  if (s === 'running' || s === 'reducing') return 'info';
  return 'warn';
}

export interface NormalizedTimelineItem {
  task_id: string;
  worker: string;
  phase: string;
  state: string;
  relStart: number;
  relEnd: number;
  retries: number;
}

function parseTimeScalar(raw: unknown): number | null {
  if (typeof raw === 'number' && Number.isFinite(raw)) return raw;
  if (typeof raw === 'string' && raw.trim()) {
    const asNum = Number(raw);
    if (Number.isFinite(asNum)) return asNum;
    const ms = Date.parse(raw);
    if (Number.isFinite(ms)) return ms / 1000;
  }
  return null;
}

export function normalizeTimeline(
  timeline: BatchJobTimelineResponse | null
): { items: NormalizedTimelineItem[]; maxEnd: number } {
  const raw = timeline?.timeline ?? [];
  if (!raw.length) return { items: [], maxEnd: 1 };

  const rawStarts = raw
    .map((t) => parseTimeScalar(t.start_ts ?? t.start))
    .filter((v): v is number => v !== null);
  const jobBaseParsed = parseTimeScalar(timeline?.started_at);
  // Sample data uses relative seconds starting at 0; live Batch Master uses epoch seconds > 1e9.
  const isEpoch = (rawStarts[0] ?? 0) > 1_000_000_000;
  const baseTs = isEpoch
    ? Math.min(...rawStarts, jobBaseParsed ?? rawStarts[0])
    : 0;
  const nowSec = Date.now() / 1000;

  const items: NormalizedTimelineItem[] = raw.map((t) => {
    const sAbs = parseTimeScalar(t.start_ts ?? t.start);
    const eAbs = parseTimeScalar(t.end_ts ?? t.end);
    const relStart = sAbs !== null ? Math.max(0, sAbs - baseTs) : 0;
    let relEnd: number;
    if (eAbs !== null) {
      relEnd = Math.max(relStart + 0.1, eAbs - baseTs);
    } else if (typeof t.duration_s === 'number' && Number.isFinite(t.duration_s)) {
      relEnd = relStart + Math.max(0.1, t.duration_s);
    } else if (isEpoch && sAbs !== null && String(t.state).toLowerCase() === 'running') {
      relEnd = Math.max(relStart + 0.4, nowSec - baseTs);
    } else {
      relEnd = relStart + 0.5;
    }
    return {
      task_id: t.task_id,
      worker: t.worker || '',
      phase: t.phase || 'map',
      state: t.state || 'queued',
      relStart,
      relEnd,
      retries: Number(t.retries ?? 0),
    };
  });

  const maxEnd = Math.max(1, ...items.map((i) => i.relEnd));
  return { items, maxEnd };
}

function extractResultPairs(result: BatchJobResultResponse | null): {
  pairs: Array<[string, string]>;
  rowCount: number;
} {
  if (!result) return { pairs: [], rowCount: 0 };
  let pairs: Array<[string, string]> = [];
  if (Array.isArray(result.top_50)) {
    pairs = result.top_50.slice(0, 10).map((entry) => {
      if (Array.isArray(entry)) return [String(entry[0] ?? ''), String(entry[1] ?? '')];
      const rec = entry as Record<string, unknown>;
      if ('key' in rec && 'value' in rec) return [String(rec.key), String(rec.value)];
      return [JSON.stringify(entry), '—'];
    });
  } else if (result.top_50 && typeof result.top_50 === 'object') {
    pairs = Object.entries(result.top_50)
      .slice(0, 10)
      .map(([k, v]) => [k, String(v)]);
  } else if (Array.isArray(result.rows)) {
    pairs = result.rows.slice(0, 10).map((r) => [String(r.key), String(r.value)]);
  }
  const rowCount = Array.isArray(result.rows)
    ? result.rows.length
    : Number(result.rows ?? pairs.length);
  return { pairs, rowCount };
}

export const JobInspectDrawer: React.FC<JobInspectDrawerProps> = ({
  job,
  session,
  connectionMode,
  onClose,
  onRetry,
  onCancel,
  onUnauthorized,
}) => {
  const isSim = connectionMode === 'simulation';
  const canOp = canOperate(session);
  const [detail, setDetail] = useState<BatchJobRecord | null>(null);
  const [timeline, setTimeline] = useState<BatchJobTimelineResponse | null>(null);
  const [result, setResult] = useState<BatchJobResultResponse | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (!job) {
      setDetail(null);
      setTimeline(null);
      setResult(null);
      return undefined;
    }
    if (isSim || !session.token) {
      setDetail(job);
      setTimeline({ ...SAMPLE_BATCH_TIMELINE, job_id: job.job_id, state: job.state });
      setResult(null);
      return undefined;
    }
    let cancelled = false;
    setBusy(true);
    void (async () => {
      try {
        const [d, tl] = await Promise.all([
          fetchBatchJob(session.token, job.job_id).catch(() => job),
          fetchBatchTimeline(session.token, job.job_id).catch(() => null),
        ]);
        if (cancelled) return;
        setDetail(d);
        setTimeline(tl);
        if (String(d.state).toLowerCase() === 'completed') {
          const res = await fetchBatchResult(session.token, job.job_id).catch(() => null);
          if (!cancelled) setResult(res);
        } else {
          setResult(null);
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) {
          onUnauthorized();
        }
      } finally {
        if (!cancelled) setBusy(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [job, isSim, session.token, onUnauthorized]);

  const active = detail || job;
  const st = String(active?.state || '').toLowerCase();
  const tasks = [
    ...(active?.tasks ?? []),
    ...(active?.reduce_tasks ?? []),
  ];
  const mapDone = Number(active?.map_completed ?? 0);
  const mapTot = Math.max(1, Number(active?.map_total ?? (tasks.filter((t) => t.phase !== 'reduce').length || 1)));
  const { items: normalizedTimeline } = normalizeTimeline(timeline);
  const { pairs: topPairs, rowCount } = extractResultPairs(result);

  return (
    <Drawer
      open={Boolean(job)}
      eyebrow={active ? `${active.type} · ${active.input}` : undefined}
      title={active ? `Job ${active.job_id}` : 'Job Inspector'}
      onClose={onClose}
    >
      {active && (
        <div style={{ display: 'grid', gap: 14 }}>
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', flexWrap: 'wrap', gap: 8 }}>
            <Badge tone={jobStateTone(active.state)}>{active.state.toUpperCase()}</Badge>
            <div style={{ display: 'flex', gap: 6 }}>
              {canOp && (st === 'running' || st === 'queued') && (
                <button
                  type="button"
                  className="secondary-btn"
                  disabled={busy}
                  onClick={() => void onCancel(active.job_id)}
                >
                  Cancel job
                </button>
              )}
              {canOp && (st === 'failed' || st === 'cancelled') && (
                <button
                  type="button"
                  className="primary-btn"
                  disabled={busy}
                  onClick={() => void onRetry(active.job_id)}
                >
                  Retry job
                </button>
              )}
            </div>
          </div>

          <ProgressBar
            label="Map phase progress"
            value={mapDone}
            max={mapTot}
            valueText={`${mapDone}/${active.map_total ?? mapTot} maps · ${Number(active.locality_hit_pct ?? 0).toFixed(0)}% locality`}
            tone={st === 'failed' ? 'red' : 'violet'}
          />

          {active.error && (
            <div className="empty-note" style={{ color: 'var(--red)', borderColor: 'var(--red)' }}>
              {active.error}
            </div>
          )}

          <div className="divider" />
          <strong style={{ fontSize: 12 }}>Task Execution &amp; Events ({normalizedTimeline.length || tasks.length})</strong>
          {busy ? (
            <div className="small muted">Loading task timeline...</div>
          ) : normalizedTimeline.length > 0 ? (
            <div className="table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Task</th>
                    <th>Worker</th>
                    <th>Span</th>
                    <th>Status</th>
                  </tr>
                </thead>
                <tbody>
                  {normalizedTimeline.map((t, idx) => (
                    <tr key={`${t.task_id}-${t.phase}-${t.worker}-${idx}`}>
                      <td className="mono">{t.task_id} ({t.phase})</td>
                      <td className="mono">{t.worker || '—'}</td>
                      <td className="mono">{t.relStart.toFixed(1)}s–{t.relEnd.toFixed(1)}s</td>
                      <td>
                        <Badge tone={jobStateTone(t.state)}>
                          {t.state}
                          {t.retries > 0 ? ` (r${t.retries})` : ''}
                        </Badge>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : (
            <div className="empty-note">No task timeline events emitted yet.</div>
          )}

          {result && (
            <>
              <div className="divider" />
              <strong style={{ fontSize: 12 }}>
                Output Summary ({result.total_keys ?? topPairs.length} keys · {rowCount} rows)
              </strong>
              {topPairs.length > 0 ? (
                <div className="table-wrap">
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Key</th>
                        <th style={{ textAlign: 'right' }}>Value</th>
                      </tr>
                    </thead>
                    <tbody>
                      {topPairs.map(([k, v], idx) => (
                        <tr key={`${k}-${idx}`}>
                          <td className="mono">{k}</td>
                          <td className="mono" style={{ textAlign: 'right' }}>{v}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              ) : (
                <div className="small muted">Result parts committed ({result.parts?.length ?? 0} files).</div>
              )}
            </>
          )}
        </div>
      )}
    </Drawer>
  );
};
