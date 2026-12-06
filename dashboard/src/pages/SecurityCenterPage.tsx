import React, { useCallback, useEffect, useMemo, useState } from 'react';
import type { AuthSession, ModuleDef, SentinelState } from '../types/sentinel.js';
import type {
  AuditLogEntry,
  SecurityFinding,
  SecurityPostureResponse,
  SimulateAttackResponse,
} from '../types/p37_p38.js';
import { ApiError } from '../lib/api.js';
import {
  fetchAuditLog,
  fetchSecurityPosture,
  runSecurityPlaybook,
  simulateSecurityAttack,
  updateSecurityConfig,
} from '../lib/p37_p38Api.js';
import { canAdmin, canOperate } from '../lib/auth.js';
import { SAMPLE_AUDIT_LOGS, SAMPLE_SECURITY_POSTURE } from '../lib/p37_p38SampleData.js';
import { Badge, PageHero, Panel, Table } from '../components/ui/index.js';
import { Modal } from '../components/shell/Modal.js';
import { FindingDrawer, PlaybookApprovalBody, severityTone } from '../components/security/FindingDrawer.js';
import { SecuritySideStack, type PendingPlaybook } from '../components/security/SecuritySideStack.js';

export interface SecurityCenterPageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
  onUpdateSession?: (next: AuthSession) => void;
}

const ATTACK_ANGLES: Record<string, number> = {
  flood: 25,
  bruteforce: 95,
  oversize: 165,
  injection: 235,
  cross_tenant: 305,
};

const EMPTY_LIVE_POSTURE: SecurityPostureResponse = {
  score: 100,
  threat_level: 'NOMINAL',
  signals_per_hour: 0,
  failed_logins: 0,
  failed_logins_1h: 0,
  lockouts: [],
  active_lockouts_count: 0,
  blocked_requests_by_type: { flood: 0, bruteforce: 0, oversize: 0, injection: 0, cross_tenant: 0 },
  total_blocked: 0,
  active_admin_sessions: 0,
  total_active_sessions: 0,
  sessions: [],
  token_generation: 1,
  defences: { jwt_auth: true, login_lockout: true, rate_limiting: true, input_validation: true },
  rate_limit_per_s: { gold: 50, silver: 20, bronze: 5 },
  isolated_tenants: [],
  lockdown_active: false,
  last_20_findings: [],
};

export const SecurityCenterPage: React.FC<SecurityCenterPageProps> = ({
  moduleDef,
  session,
  state,
  onNotify,
  onUnauthorized,
  onUpdateSession,
}) => {
  const isSim = state.connectionMode === 'simulation';
  const canOp = canOperate(session);
  const isAdmin = canAdmin(session);

  const [loading, setLoading] = useState(false);
  const [posture, setPosture] = useState<SecurityPostureResponse>(() =>
    isSim ? SAMPLE_SECURITY_POSTURE : EMPTY_LIVE_POSTURE
  );
  const [auditLogs, setAuditLogs] = useState<AuditLogEntry[]>(() => (isSim ? SAMPLE_AUDIT_LOGS : []));
  const [selectedFinding, setSelectedFinding] = useState<SecurityFinding | null>(null);
  const [simBusy, setSimBusy] = useState(false);
  const [simResult, setSimResult] = useState<SimulateAttackResponse | null>(null);
  const [pendingPlaybook, setPendingPlaybook] = useState<PendingPlaybook | null>(null);
  const [playbookBusy, setPlaybookBusy] = useState(false);

  const loadAll = useCallback(
    async (showToast = false, quiet = false) => {
      if (isSim || !session.token) {
        setPosture(SAMPLE_SECURITY_POSTURE);
        setAuditLogs(SAMPLE_AUDIT_LOGS);
        return;
      }
      if (!quiet) setLoading(true);
      try {
        const [pRes, aRes] = await Promise.all([
          fetchSecurityPosture(session.token),
          isAdmin ? fetchAuditLog(session.token, 25).catch(() => []) : Promise.resolve([]),
        ]);
        setPosture(pRes);
        setAuditLogs(Array.isArray(aRes) ? aRes : []);
        if (showToast) {
          onNotify('Security posture updated', `Score ${pRes.score}/100 · ${pRes.threat_level}`, 'green');
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
        if (showToast) {
          onNotify('Posture load failed', err instanceof Error ? err.message : 'Error', 'red');
        }
      } finally {
        if (!quiet) setLoading(false);
      }
    },
    [isSim, session.token, isAdmin, onNotify, onUnauthorized]
  );

  useEffect(() => {
    void loadAll(false);
    if (isSim || !session.token) return undefined;
    const timer = setInterval(() => void loadAll(false, true), 5000);
    return () => clearInterval(timer);
  }, [loadAll, isSim, session.token]);

  const handleToggleDefence = async (
    key: 'login_lockout' | 'rate_limiting' | 'input_validation',
    nextVal: boolean
  ) => {
    if (!isAdmin) return;
    if (isSim || !session.token) {
      setPosture((p) => ({ ...p, defences: { ...p.defences, [key]: nextVal } }));
      return;
    }
    try {
      await updateSecurityConfig(session.token, { [key]: nextVal });
      onNotify('Defence switched', `${key} set ${nextVal ? 'ON' : 'OFF'}.`, nextVal ? 'green' : 'amber');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Update failed', err instanceof Error ? err.message : 'Admin required', 'red');
    }
  };

  const handleSimulateAttack = async (attackType: string) => {
    if (!canOp) return;
    if (isSim || !session.token) {
      setSimResult({
        attack_type: attackType,
        requests_sent: 8,
        blocked: 6,
        rate_limited: attackType === 'flood' ? 6 : 0,
        status_codes: { '429': 6, '200': 2 },
        gateway_reachable: false,
        note: 'Simulated probe in offline demo mode.',
      });
      return;
    }
    setSimBusy(true);
    try {
      const count = attackType === 'flood' ? 24 : 8;
      const res = await simulateSecurityAttack(session.token, attackType, count);
      setSimResult(res);
      onNotify('Attack simulation complete', `${attackType}: blocked ${res.blocked}/${res.requests_sent}.`, 'amber');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Simulation failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setSimBusy(false);
    }
  };

  const handleExecutePlaybook = async () => {
    if (!pendingPlaybook || !isAdmin) return;
    if (isSim || !session.token) {
      if (pendingPlaybook.action === 'lockdown_rate_limits') {
        setPosture((p) => ({ ...p, lockdown_active: true }));
      } else if (pendingPlaybook.action === 'restore_rate_limits') {
        setPosture((p) => ({ ...p, lockdown_active: false }));
      } else if (pendingPlaybook.action === 'rotate_tokens') {
        setPosture((p) => ({ ...p, token_generation: p.token_generation + 1 }));
      }
      onNotify('Playbook executed (Simulation)', `${pendingPlaybook.label} completed.`, 'violet');
      setPendingPlaybook(null);
      return;
    }
    setPlaybookBusy(true);
    try {
      const res = await runSecurityPlaybook(session.token, pendingPlaybook.action, {
        tenant: pendingPlaybook.tenant,
        isolate: pendingPlaybook.isolate,
        active: pendingPlaybook.action === 'lockdown_rate_limits',
      });
      if (pendingPlaybook.action === 'rotate_tokens' && typeof res.access_token === 'string' && onUpdateSession) {
        onUpdateSession({ ...session, token: res.access_token });
      }
      onNotify('Playbook executed', `${pendingPlaybook.label} succeeded.`, 'green');
      setPendingPlaybook(null);
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Playbook failed', err instanceof Error ? err.message : 'Admin required', 'red');
    } finally {
      setPlaybookBusy(false);
    }
  };

  // Compute deterministic radar coordinates around center by attack type & recency index
  const radarBlips = useMemo(() => {
    return posture.last_20_findings.slice(0, 14).map((f, idx) => {
      const baseDeg = ATTACK_ANGLES[f.attack_type] ?? ((idx * 53) % 360);
      const deg = baseDeg + ((idx % 5) - 2) * 10;
      const radiusPct = 16 + ((idx * 7) % 28);
      const rad = (deg * Math.PI) / 180;
      return {
        finding: f,
        x: 50 + radiusPct * Math.cos(rad),
        y: 50 + radiusPct * Math.sin(rad),
      };
    });
  }, [posture.last_20_findings]);

  return (
    <div>
      <PageHero
        eyebrow="SENTINEL / MODULE 06 · INTELLIGENCE"
        title="Advanced Cyber Defense Center"
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        onRefresh={() => void loadAll(true)}
        refreshing={loading}
        primaryLabel="Run security scan"
        primaryHidden={!canOp}
        onPrimaryAction={() => void handleSimulateAttack('flood')}
        badgeText={isSim ? 'SIMULATED' : posture.threat_level}
      />

      {/* Posture Banner */}
      <div className="soc-banner">
        <div>
          <div className="eyebrow" style={{ color: '#ff8296', margin: '0 0 6px' }}>
            THREAT LEVEL · {posture.threat_level}
          </div>
          <div className="soc-score mono">
            {posture.score}
            <span>/100</span>
          </div>
          <p className="small" style={{ color: '#d8bfc9', margin: '6px 0 0' }}>
            Security posture index · {posture.last_20_findings.length} open findings · {posture.total_blocked} total blocked
          </p>
        </div>
        <div className="soc-metrics">
          <div className="soc-metric">
            <span className="soc-metric-label">SIGNALS / HOUR</span>
            <strong className="mono">{posture.signals_per_hour}</strong>
            <small>{posture.total_blocked} blocked requests</small>
          </div>
          <div className="soc-metric">
            <span className="soc-metric-label">FAILED LOGINS</span>
            <strong className="mono">{posture.failed_logins}</strong>
            <small>{posture.active_lockouts_count} active IP lockouts</small>
          </div>
          <div className="soc-metric">
            <span className="soc-metric-label">ADMIN SESSIONS</span>
            <strong className="mono">{posture.active_admin_sessions}</strong>
            <small>{posture.total_active_sessions} total active JWTs</small>
          </div>
        </div>
      </div>

      <div className="workspace-grid">
        <div style={{ display: 'grid', gap: 14, alignContent: 'start' }}>
          <Panel
            title="Threat Activity Surface"
            subtitle="Blocked signal radar by attack vector — click any blip to inspect"
            badge={`${radarBlips.length} SIGNALS`}
          >
            <div className="threat-map" aria-label="Threat signal radar surface">
              {[72, 130, 190].map((sz) => (
                <div key={sz} className="threat-ring" style={{ width: sz, height: sz }} />
              ))}
              {radarBlips.map(({ finding, x, y }) => (
                <button
                  key={finding.id}
                  type="button"
                  className={`threat-point ${finding.severity === 'critical' ? 'critical' : finding.severity === 'warning' ? 'warning' : 'info'}`}
                  style={{ left: `${x.toFixed(1)}%`, top: `${y.toFixed(1)}%` }}
                  title={`${finding.title} · ${finding.attack_type}`}
                  onClick={() => setSelectedFinding(finding)}
                />
              ))}
              {radarBlips.length === 0 && (
                <span className="small" style={{ color: '#d8bfc9', zIndex: 1 }}>
                  No active threat signals detected in the current window.
                </span>
              )}
            </div>
            <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', marginTop: 10 }}>
              {Object.entries(posture.blocked_requests_by_type).map(([kind, cnt]) => (
                <span className="tag mono" key={kind}>{kind}: {cnt}</span>
              ))}
            </div>
          </Panel>

          <Panel
            title="Detection Queue (Last 20 Findings)"
            subtitle="Click a row to inspect event provenance & payload details"
            badge={`${posture.last_20_findings.length} FINDINGS`}
          >
            <Table
              rows={posture.last_20_findings}
              rowKey={(r) => r.id}
              onRowClick={(r) => setSelectedFinding(r)}
              emptyMessage="No security findings recorded yet. Run an attack simulator probe to test blocks."
              columns={[
                { key: 'title', header: 'Finding', render: (r) => <strong>{r.title}</strong> },
                { key: 'type', header: 'Vector', render: (r) => <span className="mono">{r.attack_type}</span> },
                {
                  key: 'severity',
                  header: 'Severity',
                  render: (r) => <Badge tone={severityTone(r.severity)}>{r.severity}</Badge>,
                },
                { key: 'status', header: 'Status', render: (r) => <span className="tag">{r.status}</span> },
              ]}
            />
          </Panel>

          <Panel
            title="Controller Audit Log"
            subtitle="Authenticated security & state-changing requests (Admin only)"
            badge={isAdmin ? `${auditLogs.length} ROWS` : 'ADMIN ONLY'}
          >
            {isAdmin ? (
              <Table
                rows={auditLogs.slice(0, 15)}
                rowKey={(r, idx) => `${r.ts || r.time || idx}-${r.path || idx}`}
                emptyMessage="No audit entries logged yet."
                columns={[
                  { key: 'user', header: 'User', render: (r) => <span className="mono">{r.username || r.user || '—'}</span> },
                  { key: 'role', header: 'Role', render: (r) => <span className="tag">{r.role || '—'}</span> },
                  { key: 'action', header: 'Request', render: (r) => <span className="mono">{r.method || ''} {r.path || r.action || ''}</span> },
                  { key: 'status', header: 'Status', align: 'right', render: (r) => <span className="mono">{r.status_code ?? r.status ?? '—'}</span> },
                ]}
              />
            ) : (
              <div className="empty-note">Audit logs require Administrator permissions (`/api/audit` returns HTTP 403 for {session.role}).</div>
            )}
          </Panel>
        </div>

        <SecuritySideStack
          posture={posture}
          canOp={canOp}
          isAdmin={isAdmin}
          simBusy={simBusy}
          simResult={simResult}
          onSimulateAttack={(t) => void handleSimulateAttack(t)}
          onToggleDefence={(k, v) => void handleToggleDefence(k, v)}
          onRequestPlaybook={(pb) => setPendingPlaybook(pb)}
        />
      </div>

      <FindingDrawer finding={selectedFinding} onClose={() => setSelectedFinding(null)} />

      <Modal
        open={Boolean(pendingPlaybook)}
        eyebrow="AUDIT LOGGED CONTROLLER ACTION"
        title="Approve Security Playbook"
        onClose={() => setPendingPlaybook(null)}
      >
        <PlaybookApprovalBody
          pendingAction={pendingPlaybook}
          busy={playbookBusy}
          session={session}
          onCancel={() => setPendingPlaybook(null)}
          onConfirm={() => void handleExecutePlaybook()}
        />
      </Modal>
    </div>
  );
};
