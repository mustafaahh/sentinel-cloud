import React, { useState } from 'react';
import type {
  SecurityPostureResponse,
  SimulateAttackResponse,
} from '../../types/p37_p38.js';
import { Badge, Panel, ProgressBar, SidePanelStack } from '../ui/index.js';

export type PendingPlaybook = {
  action: 'lockdown_rate_limits' | 'restore_rate_limits' | 'rotate_tokens' | 'isolate_tenant';
  label: string;
  impact: string;
  tenant?: string;
  isolate?: boolean;
};

export interface SecuritySideStackProps {
  posture: SecurityPostureResponse;
  canOp: boolean;
  isAdmin: boolean;
  simBusy: boolean;
  simResult: SimulateAttackResponse | null;
  onSimulateAttack: (attackType: string) => void;
  onToggleDefence: (key: 'login_lockout' | 'rate_limiting' | 'input_validation', nextVal: boolean) => void;
  onRequestPlaybook: (pb: PendingPlaybook) => void;
}

const ATTACK_TYPES = [
  { id: 'flood', label: 'Flood' },
  { id: 'bruteforce', label: 'Brute Force' },
  { id: 'oversize', label: 'Oversize' },
  { id: 'injection', label: 'Injection' },
  { id: 'cross_tenant', label: 'Cross-Tenant' },
];

export const SecuritySideStack: React.FC<SecuritySideStackProps> = ({
  posture,
  canOp,
  isAdmin,
  simBusy,
  simResult,
  onSimulateAttack,
  onToggleDefence,
  onRequestPlaybook,
}) => {
  const [targetTenant, setTargetTenant] = useState<'gold' | 'silver' | 'bronze'>('bronze');
  const isTargetIsolated = posture.isolated_tenants.includes(targetTenant);

  return (
    <SidePanelStack>
      <Panel title="Access Integrity" subtitle="Verified controller auth & session metrics (no synthetic MFA)" badge={`v${posture.token_generation}`}>
        <div style={{ display: 'grid', gap: 10 }}>
          <ProgressBar
            label="Failed logins (1h / total)"
            value={Math.min(100, posture.failed_logins * 10)}
            valueText={`${posture.failed_logins_1h} / ${posture.failed_logins}`}
            tone={posture.failed_logins_1h > 4 ? 'amber' : 'violet'}
          />
          <ProgressBar
            label="Active IP lockouts"
            value={Math.min(100, posture.active_lockouts_count * 25)}
            valueText={`${posture.active_lockouts_count} active`}
            tone={posture.active_lockouts_count > 0 ? 'red' : 'green'}
          />
          <ProgressBar
            label="Active admin sessions"
            value={Math.min(100, posture.active_admin_sessions * 25)}
            valueText={`${posture.active_admin_sessions} admin / ${posture.total_active_sessions} total`}
            tone="cyan"
          />
          <div className="small muted">
            MFA telemetry is omitted because MFA is not configured in the controller auth backend.
          </div>
        </div>
      </Panel>

      <Panel title="Response Playbooks" subtitle="High-impact containment requires admin approval" badge={isAdmin ? 'ADMIN READY' : 'ADMIN ONLY'}>
        <div style={{ display: 'grid', gap: 8 }}>
          {posture.lockdown_active ? (
            <button
              type="button"
              className="secondary-btn"
              disabled={!isAdmin}
              onClick={() =>
                onRequestPlaybook({
                  action: 'restore_rate_limits',
                  label: 'Restore rate limits',
                  impact: 'Restores default Gold/Silver/Bronze rate ceilings from config.yaml.',
                })
              }
            >
              Restore default rate limits
            </button>
          ) : (
            <button
              type="button"
              className="primary-btn"
              disabled={!isAdmin}
              onClick={() =>
                onRequestPlaybook({
                  action: 'lockdown_rate_limits',
                  label: 'Lock down rate limits',
                  impact: 'Throttles all tenant rate limits to 25% of baseline (min 1 req/s) across API pods.',
                })
              }
            >
              Lock down rate limits (25%)
            </button>
          )}

          <button
            type="button"
            className="secondary-btn"
            disabled={!isAdmin}
            onClick={() =>
              onRequestPlaybook({
                action: 'rotate_tokens',
                label: 'Rotate signing tokens',
                impact: 'Increments JWT signing generation and invalidates all previously issued user tokens (returns fresh admin token).',
              })
            }
          >
            Rotate tokens (now v{posture.token_generation})
          </button>

          <div style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
            <select
              className="input-ctrl"
              aria-label="Target tenant to isolate"
              value={targetTenant}
              onChange={(e) => setTargetTenant(e.target.value as 'gold' | 'silver' | 'bronze')}
              style={{ flex: 1 }}
            >
              <option value="bronze">bronze</option>
              <option value="silver">silver</option>
              <option value="gold">gold</option>
            </select>
            <button
              type="button"
              className="secondary-btn"
              disabled={!isAdmin}
              onClick={() =>
                onRequestPlaybook({
                  action: 'isolate_tenant',
                  label: isTargetIsolated ? `Un-isolate ${targetTenant}` : `Isolate ${targetTenant}`,
                  tenant: targetTenant,
                  isolate: !isTargetIsolated,
                  impact: isTargetIsolated
                    ? `Restores API access for tenant '${targetTenant}'.`
                    : `Blocks API KV requests for tenant '${targetTenant}' across API pods.`,
                })
              }
            >
              {isTargetIsolated ? 'Un-isolate' : 'Isolate tenant'}
            </button>
          </div>
        </div>
      </Panel>

      <Panel title="Attack Simulator" subtitle="Controlled security probe against local gateway/controller" badge="SANDBOXED">
        <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
          {ATTACK_TYPES.map((atk) => (
            <button
              key={atk.id}
              type="button"
              className="secondary-btn"
              style={{ padding: '5px 9px', fontSize: 11 }}
              disabled={!canOp || simBusy}
              onClick={() => onSimulateAttack(atk.id)}
            >
              {atk.label}
            </button>
          ))}
        </div>
        {simResult && (
          <div style={{ marginTop: 10, padding: 9, borderRadius: 8, background: 'var(--surface2)', border: '1px solid var(--line)', fontSize: 11 }}>
            <strong className="mono">{simResult.attack_type}</strong> · sent {simResult.requests_sent} · blocked {simResult.blocked} · 429s {simResult.rate_limited}
            {simResult.note && <div className="muted" style={{ marginTop: 4 }}>{simResult.note}</div>}
          </div>
        )}
      </Panel>

      <Panel title="Defence Switches" subtitle="Runtime enforcement across controller and API pods" badge={isAdmin ? 'ADMIN' : 'READ-ONLY'}>
        <div>
          <div className="defence-row">
            <div>
              <strong style={{ fontSize: 12 }}>JWT RBAC Auth</strong>
              <div className="small muted">Locked ON in controller startup config</div>
            </div>
            <Badge tone={posture.defences.jwt_auth ? 'ok' : 'warn'}>
              {posture.defences.jwt_auth ? 'ON' : 'OFF'}
            </Badge>
          </div>

          {(['login_lockout', 'rate_limiting', 'input_validation'] as const).map((k) => {
            const on = Boolean(posture.defences[k]);
            return (
              <div className="defence-row" key={k}>
                <div>
                  <strong style={{ fontSize: 12 }}>{k.replace('_', ' ').toUpperCase()}</strong>
                  <div className="small muted">{on ? 'Actively enforcing' : 'Paused (testing)'}</div>
                </div>
                <button
                  type="button"
                  className={on ? 'primary-btn' : 'secondary-btn'}
                  style={{ padding: '4px 10px', fontSize: 11 }}
                  disabled={!isAdmin}
                  onClick={() => onToggleDefence(k, !on)}
                >
                  {on ? 'ON' : 'OFF'}
                </button>
              </div>
            );
          })}
        </div>
      </Panel>
    </SidePanelStack>
  );
};
