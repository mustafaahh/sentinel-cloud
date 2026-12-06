import React, { useEffect, useState } from 'react';
import type { AuthSession } from '../../types/sentinel.js';
import type { SecurityFinding } from '../../types/p37_p38.js';
import { Badge } from '../ui/index.js';
import { Drawer } from '../shell/Drawer.js';

export interface FindingDrawerProps {
  finding: SecurityFinding | null;
  onClose: () => void;
}

export function severityTone(sev: string): 'ok' | 'warn' | 'bad' | 'info' {
  const s = sev.toLowerCase();
  if (s === 'critical' || s === 'high') return 'bad';
  if (s === 'warning' || s === 'medium') return 'warn';
  return 'info';
}

export const FindingDrawer: React.FC<FindingDrawerProps> = ({ finding, onClose }) => (
  <Drawer
    open={Boolean(finding)}
    eyebrow={finding ? `${finding.id} · ${finding.source}` : undefined}
    title={finding ? finding.title : 'Security Finding'}
    onClose={onClose}
  >
    {finding && (
      <div style={{ display: 'grid', gap: 12 }}>
        <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
          <Badge tone={severityTone(finding.severity)}>{finding.severity.toUpperCase()}</Badge>
          <span className="tag">{finding.status.toUpperCase()}</span>
          <span className="tag mono">{finding.attack_type}</span>
        </div>
        <div style={{ border: '1px solid var(--line)', borderRadius: 10, padding: 12, background: 'var(--surface2)' }}>
          <div className="small muted">Detection Summary</div>
          <div style={{ marginTop: 4, fontSize: 13 }}>{finding.message || 'Security event recorded.'}</div>
        </div>
        <div className="small muted mono">Timestamp: {finding.ts || '—'}</div>
        {finding.data && Object.keys(finding.data).length > 0 && (
          <div>
            <strong style={{ fontSize: 12 }}>Telemetry Metadata</strong>
            <pre
              className="mono"
              style={{
                marginTop: 6,
                padding: 10,
                borderRadius: 10,
                background: 'var(--surface2)',
                border: '1px solid var(--line)',
                fontSize: 11,
                overflowX: 'auto',
              }}
            >
              {JSON.stringify(finding.data, null, 2)}
            </pre>
          </div>
        )}
      </div>
    )}
  </Drawer>
);

export interface PlaybookApprovalModalProps {
  pendingAction: {
    action: 'lockdown_rate_limits' | 'restore_rate_limits' | 'rotate_tokens' | 'isolate_tenant';
    label: string;
    impact: string;
    tenant?: string;
    isolate?: boolean;
  } | null;
  busy: boolean;
  session: AuthSession;
  onCancel: () => void;
  onConfirm: () => void;
}

export const PlaybookApprovalBody: React.FC<PlaybookApprovalModalProps> = ({
  pendingAction,
  busy,
  session,
  onCancel,
  onConfirm,
}) => {
  const [confirmText, setConfirmText] = useState('');
  useEffect(() => {
    setConfirmText('');
  }, [pendingAction]);
  if (!pendingAction) return null;
  const requiresTyped = pendingAction.action === 'rotate_tokens' || pendingAction.action === 'lockdown_rate_limits';
  const ok = !requiresTyped || confirmText.trim().toUpperCase() === 'CONFIRM';

  return (
    <div style={{ display: 'grid', gap: 12 }}>
      <div style={{ border: '1px solid var(--amber)', borderRadius: 10, padding: 12, background: 'rgba(241, 183, 92, 0.08)' }}>
        <strong style={{ fontSize: 12 }}>High-Impact Security Playbook · {pendingAction.label}</strong>
        <p className="small" style={{ marginTop: 6, marginBottom: 0 }}>{pendingAction.impact}</p>
        <div className="small muted mono" style={{ marginTop: 6 }}>
          Approver: {session.username} ({session.role})
        </div>
      </div>

      {requiresTyped && (
        <label className="form-field">
          <span>Type CONFIRM to authorize</span>
          <input
            className="input-ctrl mono"
            value={confirmText}
            onChange={(e) => setConfirmText(e.target.value)}
            placeholder="CONFIRM"
          />
        </label>
      )}

      <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
        <button type="button" className="secondary-btn" onClick={onCancel} disabled={busy}>
          Cancel
        </button>
        <button
          type="button"
          className="primary-btn"
          disabled={busy || !ok}
          onClick={onConfirm}
        >
          {busy ? 'Executing...' : `Approve & Execute`}
        </button>
      </div>
    </div>
  );
};
