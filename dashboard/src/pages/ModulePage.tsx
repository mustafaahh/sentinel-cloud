import React from 'react';
import type {
  AuthSession,
  ModuleDef,
  SentinelState,
} from '../types/sentinel.js';
import { canOperate } from '../lib/auth.js';
import { EmptyState, KpiCard, PageHero, Skeleton } from '../components/ui/index.js';

export interface ModulePageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  refreshing: boolean;
  onRefresh: () => void;
  onOpenAlerts: () => void;
  onOpenAi: () => void;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
}

const MUTATING_PRIMARY_MODULES = new Set(['storage', 'filesystem', 'jobs', 'scheduler', 'deploy']);

export const ModulePage: React.FC<ModulePageProps> = ({
  moduleDef,
  session,
  state,
  refreshing,
  onRefresh,
  onOpenAlerts,
  onOpenAi,
  onNotify,
}) => {
  const isOperator = canOperate(session);
  const isMutatingPrimary = MUTATING_PRIMARY_MODULES.has(moduleDef.id);
  const hidePrimary = isMutatingPrimary && !isOperator;
  const isSim = state.connectionMode === 'simulation';
  const ov = state.overview;

  const handlePrimaryAction = () => {
    if (moduleDef.id === 'control' || moduleDef.id === 'security') {
      onOpenAlerts();
      return;
    }
    if (moduleDef.id === 'insights') {
      onOpenAi();
      return;
    }
    onNotify(
      moduleDef.name,
      `${moduleDef.primaryActionLabel} will be interactive when this module workspace is enabled.`,
      'violet'
    );
  };

  return (
    <div>
      <PageHero
        eyebrow={moduleDef.kicker}
        title={moduleDef.name}
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        onRefresh={onRefresh}
        refreshing={refreshing}
        primaryLabel={moduleDef.primaryActionLabel}
        onPrimaryAction={handlePrimaryAction}
        primaryHidden={hidePrimary}
        badgeText={isSim ? 'SIMULATED' : undefined}
      />

      {moduleDef.id === 'control' && (
        <div className="grid kpi-grid" aria-label="Cluster overview metrics">
          {ov ? (
            <>
              <KpiCard
                label="Managed nodes"
                value={ov.total_nodes}
                footnote={`${ov.healthy_nodes}/${ov.total_nodes} healthy across ${ov.zones.length} zones`}
                trend={ov.healthy_nodes === ov.total_nodes ? 'up' : 'down'}
              />
              <KpiCard
                label="Service availability"
                value={`${ov.availability_pct.toFixed(2)}%`}
                footnote={`SLA status: ${ov.sla_status.toUpperCase()}`}
                trend={ov.sla_status === 'ok' ? 'up' : 'down'}
              />
              <KpiCard
                label="Active workloads"
                value={ov.workloads.active}
                footnote={`${ov.workloads.apps_count} hosted apps · ${ov.workloads.batch_running} batch running`}
              />
              <KpiCard
                label="Open incidents"
                value={String(ov.open_incidents_count).padStart(2, '0')}
                footnote={`${ov.critical_incidents_count} critical · ${ov.warning_incidents_count} warnings`}
                trend={ov.open_incidents_count === 0 ? 'up' : 'down'}
              />
            </>
          ) : (
            [0, 1, 2, 3].map((idx) => (
              <div key={idx} className="panel kpi">
                <Skeleton width="55%" height={11} />
                <div style={{ margin: '12px 0 8px' }}>
                  <Skeleton width="42%" height={26} />
                </div>
                <Skeleton width="80%" height={10} />
              </div>
            ))
          )}
        </div>
      )}

      <EmptyState
        icon={moduleDef.icon}
        title={`${moduleDef.name} workspace`}
        description={
          moduleDef.id === 'control'
            ? 'The dashboard shell, WebSocket live store, and /api/overview telemetry are active. Interactive topology and deep telemetry panels arrive in the next milestone.'
            : `Module ${moduleDef.num} route is wired into the Sentinel shell and design system. Full interactive controls for ${moduleDef.name} arrive in an upcoming milestone.`
        }
        actionLabel="Open AI command companion"
        onAction={onOpenAi}
      />
    </div>
  );
};
