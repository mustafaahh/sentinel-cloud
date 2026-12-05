import React from 'react';
import type { ZoneStatusItem } from '../../types/sentinel.js';
import { Badge, ProgressBar } from '../ui/index.js';
import { Modal } from '../shell/Modal.js';

export interface GlobalOperationsModalProps {
  open: boolean;
  onClose: () => void;
  zones: ZoneStatusItem[];
  partitionActive: boolean;
  isSimulation: boolean;
}

const ZONE_COORDS: Record<string, { x: number; y: number; label: string }> = {
  'zone-a': { x: 185, y: 122, label: 'US-EAST · zone-a' },
  'zone-b': { x: 430, y: 115, label: 'EU-WEST · zone-b' },
  'zone-c': { x: 675, y: 165, label: 'AP-SOUTH · zone-c' },
};

const DOT_ROWS = 14;
const DOT_COLS = 34;

export const GlobalOperationsModal: React.FC<GlobalOperationsModalProps> = ({
  open,
  onClose,
  zones,
  partitionActive,
  isSimulation,
}) => {
  const zoneByName = Object.fromEntries(zones.map((z) => [z.zone, z]));

  const pins = ['zone-a', 'zone-b', 'zone-c'].map((zName, idx) => {
    const fallback = ZONE_COORDS[zName] ?? { x: 200 + idx * 220, y: 140, label: zName };
    const info = zoneByName[zName];
    return {
      zone: zName,
      x: fallback.x,
      y: fallback.y,
      label: fallback.label,
      info,
    };
  });

  // Simple stylized landmass mask for the dot-matrix field
  const isLandDot = (col: number, row: number): boolean => {
    const na = col >= 3 && col <= 10 && row >= 2 && row <= 7;
    const sa = col >= 8 && col <= 12 && row >= 8 && row <= 12;
    const eu = col >= 15 && col <= 20 && row >= 2 && row <= 6;
    const af = col >= 16 && col <= 20 && row >= 7 && row <= 11;
    const ap = col >= 22 && col <= 30 && row >= 3 && row <= 8;
    const au = col >= 26 && col <= 30 && row >= 9 && row <= 12;
    return na || sa || eu || af || ap || au;
  };

  return (
    <Modal
      open={open}
      onClose={onClose}
      eyebrow="GLOBAL OPERATIONS"
      title="Zone Topology & Routing Map"
    >
      <div className="world-map" style={{ borderRadius: 10, border: '1px solid var(--line)' }}>
        <svg viewBox="0 0 860 280" role="img" aria-label="Dot-matrix global zone map with animated routes">
          {/* Dot-matrix continental grid */}
          {Array.from({ length: DOT_ROWS }, (_, row) =>
            Array.from({ length: DOT_COLS }, (_, col) => {
              const land = isLandDot(col, row);
              return (
                <circle
                  key={`${row}-${col}`}
                  cx={28 + col * 24}
                  cy={24 + row * 18}
                  r={land ? 2.4 : 1.1}
                  fill={land ? 'var(--violet)' : 'var(--line2)'}
                  opacity={land ? 0.42 : 0.35}
                />
              );
            })
          )}

          {/* Animated routes between zones */}
          <path className="route" d="M 185 122 Q 305 42 430 115" />
          <path
            className="route"
            d="M 430 115 Q 555 68 675 165"
            style={partitionActive ? { stroke: 'var(--red)', strokeDasharray: '4 8' } : undefined}
          />
          <path
            className="route"
            d="M 185 122 Q 430 235 675 165"
            style={partitionActive ? { stroke: 'var(--red)', strokeDasharray: '4 8' } : undefined}
          />

          {/* Live zone pins */}
          {pins.map((p) => {
            const degraded = p.info?.status === 'degraded' || (partitionActive && p.zone === 'zone-c');
            const pinColor = degraded ? 'var(--amber)' : 'var(--cyan)';
            return (
              <g key={p.zone}>
                <circle
                  cx={p.x}
                  cy={p.y}
                  r={14}
                  fill={pinColor}
                  opacity={0.16}
                />
                <circle
                  className="map-pin"
                  cx={p.x}
                  cy={p.y}
                  r={6}
                  style={{ fill: pinColor }}
                />
                <text
                  x={p.x + 11}
                  y={p.y - 8}
                  fill="var(--text)"
                  fontSize="10"
                  fontFamily="DM Mono, monospace"
                >
                  {p.zone} · {p.info ? `${p.info.avg_latency_ms.toFixed(0)}ms` : '—'}
                </text>
                <text
                  x={p.x + 11}
                  y={p.y + 6}
                  fill="var(--muted)"
                  fontSize="9"
                  fontFamily="DM Mono, monospace"
                >
                  {p.info ? `${p.info.healthy}/${p.info.total} healthy` : 'no nodes'}
                </text>
              </g>
            );
          })}
        </svg>
        <div className="map-caption">
          SIMULATED GEOGRAPHIC COORDINATES · LIVE ZONE LATENCY &amp; HEALTH
          {isSimulation ? ' (SIMULATION MODE)' : ''}
        </div>
      </div>

      <div className="divider" />
      <div style={{ display: 'grid', gap: 10 }}>
        {zones.map((z) => (
          <div key={z.zone} style={{ display: 'grid', gap: 6 }}>
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8 }}>
              <div>
                <strong style={{ fontSize: 11 }}>{z.zone}</strong>
                <span className="small muted mono" style={{ marginLeft: 8 }}>
                  {z.healthy}/{z.total} healthy · {z.avg_latency_ms.toFixed(1)} ms avg
                </span>
              </div>
              <Badge tone={z.status === 'degraded' ? 'warn' : 'ok'}>
                {z.status.toUpperCase()}
              </Badge>
            </div>
            <ProgressBar
              value={z.total > 0 ? (z.healthy / z.total) * 100 : 0}
              tone={z.status === 'degraded' ? 'amber' : 'green'}
            />
          </div>
        ))}
      </div>
    </Modal>
  );
};
