import React, { useCallback, useEffect, useState } from 'react';
import type { AuthSession, ModuleDef, SentinelState, SlaSnapshot } from '../types/sentinel.js';
import type { TenantOverviewItem, TenantsOverviewResponse } from '../types/p37_p38.js';
import { ApiError, fetchSla } from '../lib/api.js';
import { downloadTextReport, fetchTenantsOverview } from '../lib/p37_p38Api.js';
import { triggerTextDownload } from '../lib/download.js';
import { SAMPLE_SLA } from '../lib/sampleData.js';
import { SAMPLE_TENANTS_OVERVIEW } from '../lib/p37_p38SampleData.js';
import {
  Badge,
  DonutGauge,
  ModuleStat,
  PageHero,
  Panel,
  ProgressBar,
  SidePanelStack,
} from '../components/ui/index.js';
import { Drawer } from '../components/shell/Drawer.js';

export interface TenantsSlaPageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

function sloTone(status: string): 'ok' | 'warn' | 'bad' {
  const s = status.toLowerCase();
  if (s === 'violated' || s === 'bad' || s === 'isolated' || s === 'at_risk') return 'bad';
  if (s === 'warning' || s === 'warn') return 'warn';
  return 'ok';
}

const EMPTY_LIVE_SLA: SlaSnapshot = {
  status: 'ok',
  window_s: 600,
  total_requests: 0,
  total_failures: 0,
  violation_minutes: 0,
  penalty: 0,
  slos: {
    availability: { current: 100, target: 99.9, unit: '%', budget_remaining_pct: 100, burn_rate: 0, status: 'ok' },
    p95: { current: 0, target: 250, unit: 'ms', budget_remaining_pct: 100, burn_rate: 0, status: 'ok' },
    p99: { current: 0, target: 500, unit: 'ms', budget_remaining_pct: 100, burn_rate: 0, status: 'ok' },
  },
};

export const TenantsSlaPage: React.FC<TenantsSlaPageProps> = ({
  moduleDef,
  session,
  state,
  onNotify,
  onUnauthorized,
}) => {
  const isSim = state.connectionMode === 'simulation';
  const [loading, setLoading] = useState(false);
  const [tenantsData, setTenantsData] = useState<TenantsOverviewResponse>(() =>
    isSim ? SAMPLE_TENANTS_OVERVIEW : { tenants: [], load_shedding: { active: false, implemented: false, note: '' } }
  );
  const [sla, setSla] = useState<SlaSnapshot>(() => (isSim ? SAMPLE_SLA : EMPTY_LIVE_SLA));
  const [selectedTenant, setSelectedTenant] = useState<TenantOverviewItem | null>(null);

  const loadAll = useCallback(
    async (showToast = false, quiet = false) => {
      if (isSim || !session.token) {
        setTenantsData(SAMPLE_TENANTS_OVERVIEW);
        setSla(SAMPLE_SLA);
        return;
      }
      if (!quiet) setLoading(true);
      try {
        const [tRes, sRes] = await Promise.all([
          fetchTenantsOverview(session.token),
          fetchSla(session.token),
        ]);
        setTenantsData(tRes);
        setSla(sRes);
        if (showToast) {
          onNotify('SLA & tenants refreshed', `Compliance ${(sRes.slos.availability.current).toFixed(2)}%.`, 'green');
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
        if (showToast) {
          onNotify('Load failed', err instanceof Error ? err.message : 'Unable to fetch tenants', 'red');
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
    const timer = setInterval(() => void loadAll(false, true), 5000);
    return () => clearInterval(timer);
  }, [loadAll, isSim, session.token]);

  const handleDownloadSlaReport = async (tenantSuffix = '') => {
    try {
      const md =
        isSim || !session.token
          ? `# Sentinel SLA Report (Simulated)\n\nAvailability: ${sla.slos.availability.current}%\np95: ${sla.slos.p95.current} ms\np99: ${sla.slos.p99.current} ms\n`
          : await downloadTextReport(session.token, '/api/sla/report.md');
      triggerTextDownload(`sentinel-sla-report${tenantSuffix}.md`, md, 'text/markdown;charset=utf-8');
      onNotify('Report downloaded', 'Saved SLA compliance Markdown report.', 'green');
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Download failed', err instanceof Error ? err.message : 'Error', 'red');
    }
  };

  const tenants = tenantsData.tenants ?? [];
  const atRiskCount = tenants.filter((t) => t.status !== 'healthy').length;
  const minBudget = Math.min(
    sla.slos.availability.budget_remaining_pct,
    sla.slos.p95.budget_remaining_pct,
    sla.slos.p99.budget_remaining_pct
  );

  const sloList = [
    { key: 'availability', label: 'Availability', entry: sla.slos.availability },
    { key: 'p95', label: 'p95 Latency', entry: sla.slos.p95 },
    { key: 'p99', label: 'p99 Latency', entry: sla.slos.p99 },
  ];

  return (
    <div>
      <PageHero
        eyebrow="SENTINEL / MODULE 05 · GOVERNANCE"
        title="Tenant and SLA Command Center"
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        onRefresh={() => void loadAll(true)}
        refreshing={loading}
        primaryLabel="SLA report"
        onPrimaryAction={() => void handleDownloadSlaReport()}
        badgeText={isSim ? 'SIMULATED' : undefined}
      />

      <div className="kpi-trio">
        <ModuleStat
          label="Active tenants"
          value={tenants.length}
          detail="Gold · Silver · Bronze tiers"
        />
        <ModuleStat
          label="SLA compliance"
          value={`${sla.slos.availability.current.toFixed(2)}%`}
          detail={`${sla.total_requests} window reqs · ${sla.total_failures} errors`}
        />
        <ModuleStat
          label="At-risk tenants"
          value={String(atRiskCount).padStart(2, '0')}
          detail={atRiskCount > 0 ? 'Isolated or rate-limit pressure' : 'All tiers within target'}
        />
      </div>

      <div className="workspace-grid">
        <div style={{ display: 'grid', gap: 14, alignContent: 'start' }}>
          <Panel
            title="Tenant Portfolio"
            subtitle="Configured tiers, gateway rate limits, and live SLA compliance"
            badge={`${tenants.length} TENANTS`}
          >
            <div className="tenant-grid">
              {tenants.map((t) => (
                <div className="tenant-card" key={t.id}>
                  <div className="tenant-card-head">
                    <div className="tenant-mark">{t.name.slice(0, 1).toUpperCase()}</div>
                    <Badge tone={sloTone(t.status)}>{t.status.toUpperCase()}</Badge>
                  </div>
                  <div>
                    <strong style={{ fontSize: 13, display: 'block' }}>{t.name}</strong>
                    <span className="small muted mono" style={{ display: 'block', marginTop: 2 }}>{t.plan} · {t.tenant_code}</span>
                  </div>

                  <div className="tenant-sla">
                    <span className="muted">Rolling Window SLA</span>
                    <strong className="mono">{t.sla_pct.toFixed(2)}%</strong>
                  </div>

                  <ProgressBar
                    label="Rate ceiling"
                    value={Math.min(100, t.rate_limit_per_s * 2)}
                    valueText={`${t.rate_limit_per_s} req/s`}
                    meta={`${t.blocked_events} blocked events recorded`}
                    tone={t.isolated ? 'red' : t.status === 'at_risk' ? 'amber' : 'violet'}
                  />

                  <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
                    <button
                      type="button"
                      className="secondary-btn"
                      style={{ flex: 1, fontSize: 11, padding: '6px 8px' }}
                      onClick={() => setSelectedTenant(t)}
                    >
                      View tenant
                    </button>
                    <button
                      type="button"
                      className="secondary-btn"
                      style={{ fontSize: 11, padding: '6px 8px' }}
                      onClick={() => void handleDownloadSlaReport(`-${t.id}`)}
                    >
                      SLA report
                    </button>
                  </div>
                </div>
              ))}
            </div>
          </Panel>

          <Panel
            title="SLO Targets & Burn Rates"
            subtitle={`Rolling ${sla.window_s}s SLA window · penalty $${sla.penalty.toFixed(2)}`}
            badge={sla.status.toUpperCase()}
          >
            <div className="tenant-grid">
              {sloList.map(({ key, label, entry }) => (
                <div
                  key={key}
                  style={{
                    border: '1px solid var(--line)',
                    borderRadius: 12,
                    padding: 12,
                    background: 'var(--surface2)',
                    display: 'grid',
                    gap: 6,
                  }}
                >
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                    <strong style={{ fontSize: 12 }}>{label}</strong>
                    <Badge tone={sloTone(entry.status)}>{entry.status}</Badge>
                  </div>
                  <div className="mono" style={{ fontSize: 20, fontWeight: 700 }}>
                    {entry.current.toFixed(2)}{entry.unit}
                  </div>
                  <div className="small muted mono">
                    Target {entry.target}{entry.unit} · Burn {entry.burn_rate.toFixed(2)}x
                  </div>
                  <ProgressBar
                    value={entry.budget_remaining_pct}
                    valueText={`${entry.budget_remaining_pct.toFixed(1)}% budget`}
                    tone={entry.budget_remaining_pct < 30 ? 'red' : 'green'}
                  />
                </div>
              ))}
            </div>
          </Panel>
        </div>

        <SidePanelStack>
          <Panel
            title="Error Budget Ring"
            subtitle="Minimum remaining budget across availability, p95, and p99"
            badge={`${minBudget.toFixed(1)}% LEFT`}
          >
            <div style={{ display: 'flex', flexDirection: 'column', alignItems: 'center', gap: 10 }}>
              <DonutGauge
                value={minBudget}
                label={sla.status.toUpperCase()}
                valueText={`${minBudget.toFixed(1)}%`}
                color={minBudget < 30 ? 'var(--red)' : minBudget < 65 ? 'var(--amber)' : 'var(--green)'}
              />
              <div className="small muted" style={{ textAlign: 'center' }}>
                {sla.violation_minutes.toFixed(2)} violation minutes in rolling {sla.window_s}s window.
              </div>
            </div>
          </Panel>

          <Panel
            title="Load Shedding Indicator"
            subtitle="Honest capacity shedding status"
            badge={tenantsData.load_shedding.active ? 'ACTIVE' : 'INACTIVE'}
          >
            <div style={{ display: 'grid', gap: 8 }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                <span className="small">Per-tenant Load Shedding</span>
                <Badge tone="warn">NOT BUILT (P27 SKIPPED)</Badge>
              </div>
              <div className="small muted">
                {tenantsData.load_shedding.note || 'Per-tenant rate limiting is actively enforced by API pods.'}
              </div>
            </div>
          </Panel>
        </SidePanelStack>
      </div>

      <Drawer
        open={Boolean(selectedTenant)}
        eyebrow={selectedTenant ? `${selectedTenant.plan} tier quota & SLA` : undefined}
        title={selectedTenant ? `${selectedTenant.name} (${selectedTenant.tenant_code})` : 'Tenant'}
        onClose={() => setSelectedTenant(null)}
      >
        {selectedTenant && (
          <div style={{ display: 'grid', gap: 12 }}>
            <Badge tone={sloTone(selectedTenant.status)}>{selectedTenant.status.toUpperCase()}</Badge>
            <ModuleStat label="Rate Limit Quota" value={`${selectedTenant.rate_limit_per_s} req/s`} detail="Runtime token-bucket cap" />
            <ModuleStat label="Rolling Window SLA" value={`${selectedTenant.sla_pct.toFixed(2)}%`} detail="Controller availability window" />
            <ModuleStat label="Blocked Security Events" value={selectedTenant.blocked_events} detail={selectedTenant.isolated ? 'Tenant currently isolated' : 'Normal access'} />
            <button
              type="button"
              className="primary-btn"
              onClick={() => void handleDownloadSlaReport(`-${selectedTenant.id}`)}
            >
              Download SLA Report (.md)
            </button>
          </div>
        )}
      </Drawer>
    </div>
  );
};
