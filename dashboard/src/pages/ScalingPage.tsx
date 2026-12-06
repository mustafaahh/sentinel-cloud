import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { AuthSession, ModuleDef, SentinelState } from '../types/sentinel.js';
import type { ExperimentResultFile } from '../types/p37_p38.js';
import type { AutoscaleConfig, AutoscaleSimulateResponse, ForecastPoint } from '../types/p39.js';
import { ApiError } from '../lib/api.js';
import { fetchExperimentResults } from '../lib/p37_p38Api.js';
import { SAMPLE_EXPERIMENTS } from '../lib/p37_p38SampleData.js';
import {
  fetchAutoscaleConfig,
  fetchAutoscaleForecast,
  simulateAutoscaleCapacity,
  startAutoscaleRamp,
  updateAutoscaleConfig,
} from '../lib/p39Api.js';
import {
  buildSimulatedCapacity,
  SAMPLE_AUTOSCALE_CONFIG,
  SAMPLE_FORECAST_POINTS,
} from '../lib/p39SampleData.js';
import { canAdmin, canOperate } from '../lib/auth.js';
import { Badge, ModuleStat, PageHero, Panel, SidePanelStack } from '../components/ui/index.js';
import { ForecastChart } from '../components/scaling/ForecastChart.js';

export interface ScalingPageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

const EMPTY_LIVE_AUTOSCALE_CONFIG: AutoscaleConfig = {
  scale_up_cpu: 75,
  scale_down_cpu: 35,
  up_window_s: 5,
  down_window_s: 30,
  cooldown_s: 20,
  mode: 'reactive',
  min_replicas: 3,
  max_replicas: 8,
  horizon_s: 15,
  slope_window_s: 10,
  desired_replicas: 3,
  current_replicas: 0,
  placement: 'spread',
};

const EMPTY_FORECAST_POINT: ForecastPoint = {
  timestamp: 0,
  time_iso: '',
  rps: 0,
  cpu: 0,
  ema_rps: 0,
  slope_rps: 0,
  forecast_rps: 0,
  predicted_cpu: 0,
  lower_rps: 0,
  upper_rps: 0,
  lower_cpu: 0,
  upper_cpu: 0,
};

export const ScalingPage: React.FC<ScalingPageProps> = ({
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
  const [loadError, setLoadError] = useState<string | null>(null);
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [metricView, setMetricView] = useState<'cpu' | 'rps'>('cpu');
  const [config, setConfig] = useState<AutoscaleConfig>(() =>
    isSim ? SAMPLE_AUTOSCALE_CONFIG : EMPTY_LIVE_AUTOSCALE_CONFIG
  );
  const [forecast, setForecast] = useState<ForecastPoint[]>(() =>
    isSim ? SAMPLE_FORECAST_POINTS : []
  );
  const [experiments, setExperiments] = useState<ExperimentResultFile[]>(() =>
    isSim ? SAMPLE_EXPERIMENTS : []
  );

  const [addVcpu, setAddVcpu] = useState(16);
  const [addMemGb, setAddMemGb] = useState(64);
  const [costTol, setCostTol] = useState(15);
  const [simResult, setSimResult] = useState<AutoscaleSimulateResponse>(() =>
    buildSimulatedCapacity(16, 64, 15, isSim ? 78 : 0)
  );
  const simSyncedRef = useRef(false);

  const loadAll = useCallback(
    async (showToast = false, quiet = false) => {
      if (isSim || !session.token) {
        setLoadError(null);
        setConfig(SAMPLE_AUTOSCALE_CONFIG);
        setForecast(SAMPLE_FORECAST_POINTS);
        setExperiments(SAMPLE_EXPERIMENTS);
        setSimResult(buildSimulatedCapacity(16, 64, 15, 78));
        simSyncedRef.current = false;
        return;
      }
      if (!quiet) setLoading(true);
      try {
        const [cfgRes, fcRes, expRes] = await Promise.all([
          fetchAutoscaleConfig(session.token),
          fetchAutoscaleForecast(session.token),
          fetchExperimentResults(session.token),
        ]);
        const nextForecast = Array.isArray(fcRes) ? fcRes : [];
        const nextFiles = expRes.files ?? [];
        setLoadError(null);
        setConfig(cfgRes);
        setForecast(nextForecast);
        setExperiments(nextFiles);
        if (!simSyncedRef.current) {
          simSyncedRef.current = true;
          if (canOp) {
            try {
              const liveSim = await simulateAutoscaleCapacity(session.token, {
                additional_vcpu: 16,
                additional_memory_gb: 64,
                cost_tolerance_pct: 15,
              });
              setSimResult(liveSim);
            } catch {
              const latestPt = nextForecast[nextForecast.length - 1];
              setSimResult(buildSimulatedCapacity(16, 64, 15, Math.max(latestPt?.predicted_cpu ?? 0, 42)));
            }
          } else {
            const latestPt = nextForecast[nextForecast.length - 1];
            setSimResult(buildSimulatedCapacity(16, 64, 15, Math.max(latestPt?.predicted_cpu ?? 0, 42)));
          }
        }
        if (showToast) {
          onNotify('Scaling center refreshed', `Mode ${cfgRes.mode.toUpperCase()} · ${nextForecast.length} forecast samples.`, 'green');
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
        const msg = err instanceof Error ? err.message : 'Failed to fetch live autoscaling telemetry';
        setLoadError(msg);
        if (showToast) {
          onNotify('Scaling load failed', msg, 'red');
        }
      } finally {
        if (!quiet) setLoading(false);
      }
    },
    [isSim, session.token, canOp, onNotify, onUnauthorized]
  );

  useEffect(() => {
    void loadAll(false);
    const timer = setInterval(() => void loadAll(false, true), 2500);
    return () => clearInterval(timer);
  }, [loadAll]);

  const handleModeToggle = async (nextMode: 'reactive' | 'predictive') => {
    if (!isAdmin || busyAction) return;
    setBusyAction('mode');
    try {
      if (isSim || !session.token) {
        setConfig((prev) => ({ ...prev, mode: nextMode }));
        onNotify('Mode updated (simulated)', `Autoscaler switched to ${nextMode.toUpperCase()}.`, 'violet');
        return;
      }
      const updated = await updateAutoscaleConfig(session.token, { mode: nextMode });
      setConfig(updated);
      onNotify('Autoscaler mode updated', `Live autoscaler is now ${updated.mode.toUpperCase()}.`, 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Mode toggle failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const handleRunRamp = async () => {
    if (!canOp || busyAction) return;
    setBusyAction('ramp');
    try {
      if (isSim || !session.token) {
        onNotify('Load ramp started (simulated)', '20 -> 220 RPS ramp running over 20s.', 'violet');
        return;
      }
      const res = await startAutoscaleRamp(session.token, { duration_s: 20, start_rps: 20, peak_rps: 220 });
      onNotify('Live load ramp started', `${res.start_rps} -> ${res.peak_rps} RPS over ${res.duration_s}s.`, 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Ramp failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const handleRunSimulate = async () => {
    setBusyAction('sim');
    const latestCpu = forecast[forecast.length - 1]?.predicted_cpu ?? 72;
    try {
      if (isSim || !session.token || !canOp) {
        const res = buildSimulatedCapacity(addVcpu, addMemGb, costTol, Math.max(latestCpu, 42));
        setSimResult(res);
        onNotify('Capacity simulation updated', `Projected peak CPU ${res.projected_peak_cpu_pct}% (+${res.headroom_pct}% headroom).`, 'violet');
        return;
      }
      const res = await simulateAutoscaleCapacity(session.token, {
        additional_vcpu: addVcpu,
        additional_memory_gb: addMemGb,
        cost_tolerance_pct: costTol,
      });
      setSimResult(res);
      onNotify('Capacity simulated', `Projected peak CPU ${res.projected_peak_cpu_pct}% (${res.recommended_replicas} replicas).`, 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Simulation failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const latest = forecast[forecast.length - 1] ?? (isSim ? SAMPLE_FORECAST_POINTS[SAMPLE_FORECAST_POINTS.length - 1] : EMPTY_FORECAST_POINT);
  const compareFile = useMemo(
    () => experiments.find((f) => f.name.includes('scaling')) ?? experiments[0] ?? null,
    [experiments]
  );

  const compareSeries = useMemo(() => {
    const rows = compareFile?.rows ?? [];
    const reactive = rows.filter((r) => String(r.mode) === 'reactive').map((r) => Number(r.p95_ms || 0));
    const predictive = rows.filter((r) => String(r.mode) === 'predictive').map((r) => Number(r.p95_ms || 0));
    const peakReact = reactive.length ? Math.max(...reactive) : Number(compareFile?.summary?.reactive?.peak_p95_ms ?? 0);
    const peakPred = predictive.length ? Math.max(...predictive) : Number(compareFile?.summary?.predictive?.peak_p95_ms ?? 0);
    const improvement = peakReact > 0 ? Math.round(((peakReact - peakPred) / peakReact) * 1000) / 10 : 0;
    return { reactive, predictive, peakReact, peakPred, improvement };
  }, [compareFile]);

  const compMax = Math.max(100, ...compareSeries.reactive, ...compareSeries.predictive);
  const compLen = Math.max(2, compareSeries.reactive.length, compareSeries.predictive.length);
  const compPath = (vals: number[]) =>
    vals
      .map((v, i) => {
        const x = 10 + (i * 500) / Math.max(1, compLen - 1);
        const y = 138 - (v / compMax) * 124;
        return `${i === 0 ? 'M' : 'L'} ${x.toFixed(1)} ${y.toFixed(1)}`;
      })
      .join(' ');

  return (
    <div>
      <PageHero
        eyebrow={moduleDef.kicker}
        title="Predictive Scaling Center"
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        onRefresh={() => void loadAll(true)}
        refreshing={loading}
        primaryLabel="Run ramp"
        primaryHidden={!canOp}
        onPrimaryAction={() => void handleRunRamp()}
        badgeText={isSim ? 'SIMULATED' : undefined}
      />

      {loadError && !isSim && (
        <div className="zero-loss-banner bad" role="alert" style={{ marginBottom: 14 }}>
          <strong>⚠ Unable to load live autoscaling telemetry</strong>
          <span>{loadError}</span>
        </div>
      )}

      <div className="grid kpi-grid">
        <ModuleStat
          label="Forecast RPS"
          value={`${latest.forecast_rps.toFixed(1)} rps`}
          detail={`Actual ${latest.rps.toFixed(1)} · band ${latest.lower_rps.toFixed(0)}–${latest.upper_rps.toFixed(0)}`}
        />
        <ModuleStat
          label={`Predicted CPU (+${config.horizon_s}s)`}
          value={`${latest.predicted_cpu.toFixed(1)}%`}
          detail={`Bounds ${latest.lower_cpu.toFixed(0)}%–${latest.upper_cpu.toFixed(0)}% · actual ${latest.cpu.toFixed(1)}%`}
        />
        <ModuleStat
          label="API Replicas"
          value={`${config.current_replicas} / ${config.max_replicas}`}
          detail={`Desired ${config.desired_replicas} · min ${config.min_replicas}`}
        />
        <ModuleStat
          label="Autoscaler Mode"
          value={config.mode.toUpperCase()}
          detail={`Up > ${config.scale_up_cpu}% · Down < ${config.scale_down_cpu}%`}
        />
      </div>

      <div className="scaling-layout">
        <div className="workspace-main">
          <Panel
            title="Demand forecast"
            subtitle={`LIVE PREDICTOR WITH LOWER/UPPER CONFIDENCE BOUNDS (+${config.horizon_s}S HORIZON)`}
            headerRight={
              <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', alignItems: 'center' }}>
                <div className="pill-tabs">
                  <button type="button" className={metricView === 'cpu' ? 'active' : ''} onClick={() => setMetricView('cpu')}>
                    CPU %
                  </button>
                  <button type="button" className={metricView === 'rps' ? 'active' : ''} onClick={() => setMetricView('rps')}>
                    RPS
                  </button>
                </div>
                <div className="pill-tabs" title={isAdmin ? 'Switch autoscaler mode' : 'Admin role required to change live mode'}>
                  <button
                    type="button"
                    className={config.mode === 'reactive' ? 'active' : ''}
                    disabled={!isAdmin || busyAction !== null}
                    onClick={() => void handleModeToggle('reactive')}
                  >
                    Reactive
                  </button>
                  <button
                    type="button"
                    className={config.mode === 'predictive' ? 'active' : ''}
                    disabled={!isAdmin || busyAction !== null}
                    onClick={() => void handleModeToggle('predictive')}
                  >
                    Predictive
                  </button>
                </div>
              </div>
            }
          >
            <div className="forecast-stage" style={{ padding: 0, background: 'transparent' }}>
              <ForecastChart
                points={forecast}
                metric={metricView}
                threshold={metricView === 'cpu' ? config.scale_up_cpu : undefined}
              />
            </div>
            <div className="scaling-toolbar">
              <span className="small muted mono">
                EMA {latest.ema_rps.toFixed(1)} rps · Slope {latest.slope_rps >= 0 ? '+' : ''}{latest.slope_rps.toFixed(2)} rps/s
                {!isAdmin && ' · Admin role needed to toggle live mode'}
              </span>
              {canOp && (
                <button
                  type="button"
                  className="secondary-btn"
                  disabled={busyAction !== null}
                  onClick={() => void handleRunRamp()}
                >
                  {busyAction === 'ramp' ? 'Starting ramp...' : 'Run ramp (20 -> 220 RPS)'}
                </button>
              )}
            </div>
          </Panel>

          <Panel
            title="Reactive vs Predictive benchmark (scaling_compare.csv)"
            subtitle="Experiment output from tools/compare_scaling.py under 20 -> 400 RPS ramp"
            headerRight={compareFile ? <Badge tone="ok">{compareSeries.improvement}% LOWER PEAK P95</Badge> : undefined}
          >
            {!compareFile ? (
              <div className="empty-note">No benchmark CSV files found in experiments/results/. Run tools/compare_scaling.py to generate scaling_compare.csv.</div>
            ) : (
              <>
                <div className="compare-metrics-row">
                  <div className="compare-stat">
                    <span>Reactive peak p95</span>
                    <strong className="mono bad">{compareSeries.peakReact.toFixed(1)} ms</strong>
                  </div>
                  <div className="compare-stat">
                    <span>Predictive peak p95</span>
                    <strong className="mono ok">{compareSeries.peakPred.toFixed(1)} ms</strong>
                  </div>
                  <div className="compare-stat">
                    <span>Latency reduction</span>
                    <strong className="mono info">{compareSeries.improvement.toFixed(1)}%</strong>
                  </div>
                </div>

                {compareSeries.reactive.length >= 2 && (
                  <div style={{ marginTop: 12 }}>
                    <svg className="svg-chart" viewBox="0 0 520 150" style={{ height: 155 }} role="img" aria-label="Reactive vs Predictive p95 comparison">
                      {[0, 1, 2, 3].map((i) => (
                        <line key={i} x1={10} y1={14 + i * 41} x2={510} y2={14 + i * 41} stroke="var(--line)" strokeWidth={1} />
                      ))}
                      <path d={compPath(compareSeries.reactive)} fill="none" stroke="var(--red)" strokeWidth={2} />
                      <path d={compPath(compareSeries.predictive)} fill="none" stroke="var(--green)" strokeWidth={2.2} />
                    </svg>
                    <div className="forecast-legend">
                      <span><i style={{ background: 'var(--red)' }} /> Reactive p95 (ms)</span>
                      <span><i style={{ background: 'var(--green)' }} /> Predictive p95 (ms)</span>
                    </div>
                  </div>
                )}
              </>
            )}
          </Panel>
        </div>

        <SidePanelStack>
          <Panel title="Capacity simulator" subtitle="What-if headroom projection" badge="WHAT-IF">
            <div className="scale-control">
              <label>
                <span>Additional vCPU</span>
                <b className="mono">{addVcpu}</b>
              </label>
              <input type="range" min={0} max={64} step={4} value={addVcpu} onChange={(e) => setAddVcpu(Number(e.target.value))} />
            </div>
            <div className="scale-control">
              <label>
                <span>Additional memory</span>
                <b className="mono">{addMemGb} GB</b>
              </label>
              <input type="range" min={0} max={256} step={16} value={addMemGb} onChange={(e) => setAddMemGb(Number(e.target.value))} />
            </div>
            <div className="scale-control">
              <label>
                <span>Cost tolerance</span>
                <b className="mono">{costTol}%</b>
              </label>
              <input type="range" min={0} max={40} step={5} value={costTol} onChange={(e) => setCostTol(Number(e.target.value))} />
            </div>

            <div className="scale-result">
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8 }}>
                <small className="muted mono">PROJECTED PEAK CPU</small>
                <Badge tone={simResult.within_cost_tolerance ? 'ok' : 'warn'}>
                  {simResult.within_cost_tolerance ? 'Within budget' : 'Over tolerance'}
                </Badge>
              </div>
              <div style={{ margin: '6px 0 4px' }}>
                <strong>{simResult.projected_peak_cpu_pct}%</strong>
              </div>
              <small className="muted">
                +{simResult.additional_vcpu} vCPU · headroom {simResult.headroom_pct}% · est. cost +{simResult.estimated_cost_delta_pct}%
              </small>
            </div>

            <button
              type="button"
              className="primary-btn"
              style={{ width: '100%', marginTop: 13 }}
              disabled={busyAction !== null}
              onClick={() => void handleRunSimulate()}
            >
              {busyAction === 'sim' ? 'Simulating...' : 'Run capacity simulation'}
            </button>
          </Panel>

          <Panel title="Capacity recommendations" subtitle="Autoscaler policy & pool actions">
            <div style={{ display: 'grid', gap: 9 }}>
              {simResult.recommendations.map((rec) => (
                <div key={rec.pool} className="env-card">
                  <div className="health-row">
                    <h4 style={{ margin: 0, fontSize: 11 }}>{rec.pool}</h4>
                    <Badge tone={rec.priority.includes('Over') || rec.priority.includes('High') ? 'warn' : 'ok'}>
                      {rec.priority}
                    </Badge>
                  </div>
                  <p className="small muted mono" style={{ marginTop: 5 }}>{rec.action}</p>
                </div>
              ))}
            </div>
          </Panel>
        </SidePanelStack>
      </div>
    </div>
  );
};
