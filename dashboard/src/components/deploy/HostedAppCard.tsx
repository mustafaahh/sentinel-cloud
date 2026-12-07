import React, { useEffect, useState } from 'react';
import type { HostedAppRecord } from '../../types/p39.js';
import { Badge, QrCode } from '../ui/index.js';

export interface HostedAppCardProps {
  app: HostedAppRecord;
  lanGatewayUrl: string;
  canOperate: boolean;
  busyAction: string | null;
  onKillReplica: (name: string) => void;
  onScale: (name: string, replicas: number) => void;
  onDelete: (name: string) => void;
  onToggleAutoscale: (name: string, nextVal: boolean) => void;
  onCopyUrl: (url: string) => void;
}

function replicaDotTone(state: string): 'ok' | 'warn' | 'bad' {
  const s = state.toLowerCase();
  if (s === 'healthy') return 'ok';
  if (s === 'failed' || s === 'replacing') return 'bad';
  return 'warn';
}

export const HostedAppCard: React.FC<HostedAppCardProps> = ({
  app,
  lanGatewayUrl,
  canOperate,
  busyAction,
  onKillReplica,
  onScale,
  onDelete,
  onToggleAutoscale,
  onCopyUrl,
}) => {
  const [showQr, setShowQr] = useState(false);
  const [targetReplicas, setTargetReplicas] = useState<number>(app.desired_replicas || 3);

  useEffect(() => {
    setTargetReplicas(app.desired_replicas || 3);
  }, [app.desired_replicas]);

  const lanPathUrl = `${lanGatewayUrl.replace(/\/+$/, '')}/apps/${encodeURIComponent(app.name)}/`;
  const publicPathUrl = lanGatewayUrl && !lanGatewayUrl.includes('localhost') ? lanPathUrl : app.path_url;
  const allHealthy = app.healthy_replicas >= app.desired_replicas && app.desired_replicas > 0;
  const statusBadge = allHealthy ? 'Healthy' : app.healthy_replicas > 0 ? 'Degraded' : 'Recovering';
  const statusTone = allHealthy ? 'ok' : app.healthy_replicas > 0 ? 'warn' : 'bad';
  const isFullStack = app.stack === 'python' || app.stack === 'node';
  const stackTag = app.sample
    ? `sample:${app.sample}`
    : isFullStack
      ? `${app.stack}:${app.port ?? (app.stack === 'python' ? 8000 : 3000)}`
      : app.source;

  const dots = app.containers.length
    ? app.containers
    : Array.from({ length: app.desired_replicas }, (_, i) => ({
        name: `app-${app.name}-${i + 1}`,
        zone: ['zone-a', 'zone-b', 'zone-c'][i % 3],
        state: 'starting',
        last_latency_ms: 0,
      }));

  return (
    <article className="app-card">
      <div className="app-card-head">
        <div>
          <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
            <strong style={{ fontSize: 15, letterSpacing: '-0.02em' }}>{app.name}</strong>
            <span className="tag">v{app.version}</span>
            <span className="tag">{stackTag}</span>
            {app.mem_limit_mb ? <span className="tag">{app.mem_limit_mb}M</span> : null}
          </div>
          <div className="small muted mono" style={{ marginTop: 3 }}>
            {app.healthy_replicas}/{app.desired_replicas} replicas up · {app.image}
          </div>
        </div>
        <Badge tone={statusTone}>{statusBadge}</Badge>
      </div>

      <div className="app-link-row">
        <a href={publicPathUrl} target="_blank" rel="noreferrer" className="app-public-link mono">
          {publicPathUrl}
        </a>
        <div style={{ display: 'flex', gap: 6, flexShrink: 0 }}>
          <button type="button" className="secondary-btn" onClick={() => onCopyUrl(publicPathUrl)}>
            Copy
          </button>
          <button
            type="button"
            className={showQr ? 'primary-btn' : 'secondary-btn'}
            onClick={() => setShowQr((v) => !v)}
          >
            {showQr ? 'Hide QR' : 'QR'}
          </button>
        </div>
      </div>

      {showQr && (
        <div className="qr-popover">
          <QrCode value={publicPathUrl} size={120} label={`QR for ${app.name}`} />
          <div style={{ minWidth: 0 }}>
            <div className="eyebrow" style={{ marginBottom: 4 }}>SCAN ON PHONE</div>
            <div className="small muted mono" style={{ wordBreak: 'break-all' }}>{publicPathUrl}</div>
            <div className="small muted" style={{ marginTop: 6 }}>
              Host link: <span className="mono">{app.host_url}</span>
            </div>
          </div>
        </div>
      )}

      <div>
        <div className="small muted mono" style={{ marginBottom: 6 }}>REPLICA DOTS (ZONE SPREAD)</div>
        <div className="replica-dots">
          {dots.map((c) => (
            <span key={c.name} className={`replica-dot ${replicaDotTone(c.state)}`} title={`${c.name} (${c.zone}) — ${c.state}`}>
              <i />
              <span>{c.name.replace(`app-${app.name}-`, '#')} · {c.zone}</span>
            </span>
          ))}
        </div>
      </div>

      <div className="app-controls-row">
        <label className="switch-label">
          <input
            type="checkbox"
            checked={app.autoscale}
            disabled={!canOperate || isFullStack || busyAction !== null}
            onChange={(e) => onToggleAutoscale(app.name, e.target.checked)}
          />
          <span>{isFullStack ? '1 replica fixed' : `Autoscale ${app.autoscale ? 'ON' : 'OFF'}`}</span>
        </label>

        {canOperate && (
          <div className="app-actions-group">
            {!isFullStack && (
              <div className="scale-inline">
                <input
                  type="number"
                  min={1}
                  max={6}
                  aria-label={`Target replicas for ${app.name}`}
                  className="input-ctrl"
                  style={{ width: 58, padding: '5px 7px', fontSize: 11 }}
                  value={targetReplicas}
                  onChange={(e) => setTargetReplicas(Math.max(1, Math.min(6, Number(e.target.value) || 1)))}
                />
                <button
                  type="button"
                  className="secondary-btn"
                  disabled={busyAction !== null}
                  onClick={() => onScale(app.name, targetReplicas)}
                >
                  {busyAction === `scale:${app.name}` ? 'Scaling...' : 'Scale'}
                </button>
              </div>
            )}
            <button
              type="button"
              className="secondary-btn"
              disabled={busyAction !== null}
              onClick={() => onKillReplica(app.name)}
            >
              {busyAction === `kill:${app.name}` ? 'Killing...' : 'Kill replica'}
            </button>
            <button
              type="button"
              className="secondary-btn danger-btn"
              disabled={busyAction !== null}
              onClick={() => onDelete(app.name)}
            >
              {busyAction === `delete:${app.name}` ? 'Deleting...' : 'Delete'}
            </button>
          </div>
        )}
      </div>
    </article>
  );
};
