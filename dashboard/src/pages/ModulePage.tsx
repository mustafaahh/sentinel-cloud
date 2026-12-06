import React from 'react';
import type {
  AuthSession,
  ModuleDef,
  SentinelState,
} from '../types/sentinel.js';
import { canOperate } from '../lib/auth.js';
import { EmptyState, PageHero } from '../components/ui/index.js';
import { ControlCenterPage } from './ControlCenterPage.js';
import { StorageLabPage } from './StorageLabPage.js';
import { FileSystemPage } from './FileSystemPage.js';
import { BatchJobsPage } from './BatchJobsPage.js';
import { SchedulerLabPage } from './SchedulerLabPage.js';
import { TenantsSlaPage } from './TenantsSlaPage.js';
import { SecurityCenterPage } from './SecurityCenterPage.js';
import { InsightsPage } from './InsightsPage.js';
import { DeployPage } from './DeployPage.js';
import { VotePage } from './VotePage.js';
import { ArenaPage } from './ArenaPage.js';
import { ScalingPage } from './ScalingPage.js';

export interface ModulePageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  acknowledgedIds: string[];
  refreshing: boolean;
  onRefresh: () => void;
  onOpenAlerts: () => void;
  onOpenIncidentCommand: () => void;
  onOpenAi: () => void;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
  onUpdateSession?: (next: AuthSession) => void;
}

const MUTATING_PRIMARY_MODULES = new Set(['jobs', 'scheduler', 'deploy']);

export const ModulePage: React.FC<ModulePageProps> = ({
  moduleDef,
  session,
  state,
  acknowledgedIds,
  refreshing,
  onRefresh,
  onOpenAlerts,
  onOpenIncidentCommand,
  onOpenAi,
  onNotify,
  onUnauthorized,
  onUpdateSession,
}) => {
  if (moduleDef.id === 'control') {
    return (
      <ControlCenterPage
        moduleDef={moduleDef}
        session={session}
        state={state}
        acknowledgedIds={acknowledgedIds}
        refreshing={refreshing}
        onRefresh={onRefresh}
        onOpenIncidentCommand={onOpenIncidentCommand}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
      />
    );
  }

  if (moduleDef.id === 'storage') {
    return (
      <StorageLabPage
        moduleDef={moduleDef}
        session={session}
        state={state}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
      />
    );
  }

  if (moduleDef.id === 'filesystem') {
    return (
      <FileSystemPage
        moduleDef={moduleDef}
        session={session}
        state={state}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
      />
    );
  }

  if (moduleDef.id === 'jobs') {
    return (
      <BatchJobsPage
        moduleDef={moduleDef}
        session={session}
        state={state}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
      />
    );
  }

  if (moduleDef.id === 'scheduler') {
    return (
      <SchedulerLabPage
        moduleDef={moduleDef}
        session={session}
        state={state}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
      />
    );
  }

  if (moduleDef.id === 'tenants') {
    return (
      <TenantsSlaPage
        moduleDef={moduleDef}
        session={session}
        state={state}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
      />
    );
  }

  if (moduleDef.id === 'security') {
    return (
      <SecurityCenterPage
        moduleDef={moduleDef}
        session={session}
        state={state}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
        onUpdateSession={onUpdateSession}
      />
    );
  }

  if (moduleDef.id === 'insights') {
    return (
      <InsightsPage
        moduleDef={moduleDef}
        session={session}
        state={state}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
      />
    );
  }

  if (moduleDef.id === 'deploy') {
    return (
      <DeployPage
        moduleDef={moduleDef}
        session={session}
        state={state}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
      />
    );
  }

  if (moduleDef.id === 'vote') {
    return (
      <VotePage
        moduleDef={moduleDef}
        session={session}
        state={state}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
      />
    );
  }

  if (moduleDef.id === 'arena') {
    return (
      <ArenaPage
        moduleDef={moduleDef}
        session={session}
        state={state}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
      />
    );
  }

  if (moduleDef.id === 'scaling') {
    return (
      <ScalingPage
        moduleDef={moduleDef}
        session={session}
        state={state}
        onNotify={onNotify}
        onUnauthorized={onUnauthorized}
      />
    );
  }

  const isOperator = canOperate(session);
  const isMutatingPrimary = MUTATING_PRIMARY_MODULES.has(moduleDef.id);
  const hidePrimary = isMutatingPrimary && !isOperator;
  const isSim = state.connectionMode === 'simulation';

  const handlePrimaryAction = () => {
    if (moduleDef.id === 'security') {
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

      <EmptyState
        icon={moduleDef.icon}
        title={`${moduleDef.name} workspace`}
        description={`Module ${moduleDef.num} route is wired into the Sentinel shell and design system. Full interactive controls for ${moduleDef.name} arrive in an upcoming milestone.`}
        actionLabel="Open AI command companion"
        onAction={onOpenAi}
      />
    </div>
  );
};
