import React, { useCallback, useEffect, useState } from 'react';
import type { ThemeMode } from '../types/sentinel.js';
import type { PublicStatusResponse } from '../types/p37_p38.js';
import { fetchPublicStatus } from '../lib/p37_p38Api.js';
import { SAMPLE_PUBLIC_STATUS } from '../lib/p37_p38SampleData.js';
import { AreaChart, Badge, ModuleStat, Panel, ProgressBar } from '../components/ui/index.js';

export interface PublicStatusPageProps {
  theme: ThemeMode;
  onToggleTheme: () => void;
  onGoToSignIn: () => void;
  isAuthenticated?: boolean;
}

function statusTone(status: string): 'ok' | 'warn' | 'bad' {
  const s = status.toLowerCase();
  if (s === 'major_outage' || s === 'outage' || s === 'violated') return 'bad';
  if (s === 'degraded' || s === 'warning') return 'warn';
  return 'ok';
}

function overallHeadline(status: string): string {
  const s = status.toLowerCase();
  if (s === 'major_outage') return 'Major Service Disruption';
  if (s === 'degraded') return 'Degraded Performance Detected';
  return 'All Systems Operational';
}

export const PublicStatusPage: React.FC<PublicStatusPageProps> = ({
  theme,
  onToggleTheme,
  onGoToSignIn,
  isAuthenticated = false,
}) => {
  const [data, setData] = useState<PublicStatusResponse | null>(null);
  const [offline, setOffline] = useState(false);
  const [statusSource, setStatusSource] = useState<'loading' | 'live' | 'sample'>('loading');

  const loadStatus = useCallback(async () => {
    try {
      const res = await fetchPublicStatus();
      setData(res);
      setOffline(false);
      setStatusSource('live');
    } catch {
      setOffline(true);
      setStatusSource('sample');
      setData((prev) => prev ?? SAMPLE_PUBLIC_STATUS);
    }
  }, []);

  useEffect(() => {
    void loadStatus();
    const timer = setInterval(() => void loadStatus(), 5000);
    return () => clearInterval(timer);
  }, [loadStatus]);

  return (
    <div className="public-status-shell" data-status-source={statusSource}>
      <div className="public-status-container">
        <header className="public-status-topbar">
          <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
            <div className="brand-mark" style={{ width: 32, height: 32 }} aria-hidden="true" />
            <div>
              <strong style={{ fontSize: 15 }}>Sentinel Cloud · Public Status</strong>
              <div className="small muted">Real-time health &amp; SLA status without authentication</div>
            </div>
          </div>
          <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
            {offline && <Badge tone="warn">SIMULATED · OFFLINE</Badge>}
            <button
              type="button"
              className="secondary-btn"
              onClick={onToggleTheme}
              aria-label="Toggle theme"
            >
              {theme === 'dark' ? '☀ Light' : '☽ Dark'}
            </button>
            <button type="button" className="primary-btn" onClick={onGoToSignIn}>
              {isAuthenticated ? 'Back to console' : 'Sign in'}
            </button>
          </div>
        </header>

        {!data ? (
          <section className="module-hero">
            <div className="hero-index">SENTINEL CLOUD / PUBLIC TELEMETRY · NO LOGIN REQUIRED</div>
            <h2>Loading live platform status...</h2>
            <p>Connecting to controller public health endpoint.</p>
          </section>
        ) : (
          <>
            <section className="module-hero">
              <div className="hero-index">SENTINEL CLOUD / PUBLIC TELEMETRY · NO LOGIN REQUIRED</div>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', flexWrap: 'wrap', gap: 12 }}>
                <div>
                  <h2>{overallHeadline(data.status)}</h2>
                  <p>
                    Updated {new Date(data.updated_at).toLocaleTimeString()} · {data.healthy_nodes}/{data.total_nodes} nodes operational
                  </p>
                </div>
                <Badge tone={statusTone(data.status)}>{data.status.toUpperCase()}</Badge>
              </div>
            </section>

            <div className="kpi-trio">
              <ModuleStat label="Platform Uptime" value={`${data.uptime_pct.toFixed(2)}%`} detail={`SLA status: ${data.sla_status.toUpperCase()}`} />
              <ModuleStat label="Gateway Throughput" value={`${data.rps.toFixed(1)} rps`} detail={`p95 ${data.p95_ms.toFixed(1)} ms · p99 ${data.p99_ms.toFixed(1)} ms`} />
              <ModuleStat label="Cluster Capacity" value={`${data.healthy_nodes}/${data.total_nodes}`} detail="Healthy managed containers" />
            </div>

            <Panel title="Service Components" subtitle="Live node group health across Sentinel Cloud planes" badge={`${data.components.length} SERVICES`}>
              <div className="public-components-grid">
                {data.components.map((c) => (
                  <div
                    key={c.name}
                    style={{
                      border: '1px solid var(--line)',
                      borderRadius: 10,
                      padding: 12,
                      background: 'var(--surface2)',
                      display: 'grid',
                      gap: 8,
                    }}
                  >
                    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 6 }}>
                      <strong style={{ fontSize: 12 }}>{c.name}</strong>
                      <Badge tone={statusTone(c.status)}>{c.status}</Badge>
                    </div>
                    <ProgressBar
                      value={c.total > 0 ? (c.healthy / c.total) * 100 : 100}
                      valueText={`${c.healthy}/${c.total} up`}
                      tone={c.status === 'operational' ? 'green' : c.status === 'degraded' ? 'amber' : 'red'}
                    />
                  </div>
                ))}
              </div>
            </Panel>

            {data.zones.length > 0 && (
              <Panel title="Availability Zones" subtitle="Fault-domain health and average response latency" badge={`${data.zones.length} ZONES`}>
                <div className="public-zones-grid">
                  {data.zones.map((z) => (
                    <div
                      key={z.zone}
                      style={{
                        border: '1px solid var(--line)',
                        borderRadius: 10,
                        padding: 12,
                        background: 'var(--surface2)',
                        display: 'grid',
                        gap: 6,
                      }}
                    >
                      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 6 }}>
                        <strong className="mono" style={{ fontSize: 12 }}>{z.zone}</strong>
                        <Badge tone={statusTone(z.status)}>{z.status}</Badge>
                      </div>
                      <div className="small muted mono">
                        {z.healthy}/{z.total} healthy · avg {Number(z.avg_latency_ms || 0).toFixed(1)} ms
                      </div>
                    </div>
                  ))}
                </div>
              </Panel>
            )}

            <div className="workspace-grid">
              <Panel title="Traffic & Latency Trend" subtitle="Sanitized recent gateway p95 latency (ms)" badge="LIVE WINDOW">
                <AreaChart
                  values={data.sparkline.map((s) => s.p95_ms)}
                  labels={
                    data.sparkline.length >= 2
                      ? [String(data.sparkline[0].time || ''), String(data.sparkline[data.sparkline.length - 1].time || '')]
                      : []
                  }
                  unit="ms"
                  interactive
                  height={150}
                  ariaLabel="Public gateway p95 latency trend"
                />
              </Panel>

              <Panel title="Active Incidents" subtitle="Unresolved service notices" badge={`${data.active_incidents.length} OPEN`}>
                {data.active_incidents.length === 0 ? (
                  <div className="empty-note">No active service incidents reported.</div>
                ) : (
                  <div style={{ display: 'grid', gap: 8 }}>
                    {data.active_incidents.map((inc, idx) => (
                      <div
                        key={inc.id || idx}
                        style={{ border: '1px solid var(--line)', borderRadius: 10, padding: 10, background: 'var(--surface2)' }}
                      >
                        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                          <strong style={{ fontSize: 12 }}>{inc.type || 'Incident'}</strong>
                          <Badge tone={statusTone(inc.severity || 'warning')}>{inc.severity || 'open'}</Badge>
                        </div>
                        <div className="small muted" style={{ marginTop: 4 }}>{inc.message}</div>
                      </div>
                    ))}
                  </div>
                )}
              </Panel>
            </div>
          </>
        )}
      </div>
    </div>
  );
};
