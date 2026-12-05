import React, { useEffect, useMemo, useRef, useState } from 'react';
import type { NodeInfo, PartitionState } from '../../types/sentinel.js';

export interface TopologyCanvasProps {
  nodes: NodeInfo[];
  partition: PartitionState;
  isSimulation: boolean;
  onSelectNode: (node: NodeInfo) => void;
}

interface PositionedNode {
  node: NodeInfo;
  x: number;
  y: number;
  baseAngle: number;
  ringIdx: number;
  phase: number;
  isolated: boolean;
}

const ROLE_ORBIT_INDEX: Record<string, number> = {
  cache: 0,
  api: 1,
  app: 2,
  storage: 3,
  worker: 4,
  chunk: 5,
};

function isNodeIsolated(node: NodeInfo, partition: PartitionState): boolean {
  if (!partition.active || !partition.groups || partition.groups.length < 2) {
    return false;
  }
  // Highlight nodes in minority partition groups (or api-3 on side 1) as isolated
  const sorted = [...partition.groups].sort((a, b) => a.length - b.length);
  const minority = new Set(sorted[0] ?? []);
  if (minority.has(node.name)) return true;
  if (node.role === 'api' && node.zone === 'zone-c' && partition.groups.length >= 2) {
    return true;
  }
  return false;
}

function colorForNode(node: NodeInfo, isolated: boolean): string {
  if (isolated) return '#9b70ff';
  const s = (node.state || '').toLowerCase();
  if (s === 'failed' || s === 'replacing') return '#ff647e';
  if (s === 'suspect' || s === 'starting' || s === 'draining') return '#f1b75c';
  return '#65d9b0';
}

function buildRelations(items: PositionedNode[]): Array<[number, number]> {
  const edges: Array<[number, number]> = [];
  const byRole = (role: string) =>
    items.map((it, idx) => ({ it, idx })).filter((x) => x.it.node.role === role);

  const apis = byRole('api');
  const storages = byRole('storage');
  const caches = byRole('cache');
  const chunks = byRole('chunk');
  const workers = byRole('worker');
  const apps = byRole('app');

  for (const a of apis) {
    for (const c of caches) {
      edges.push([a.idx, c.idx]);
    }
    for (const s of storages) {
      if (a.it.isolated === s.it.isolated) {
        edges.push([a.idx, s.idx]);
      }
    }
    for (const ap of apps) {
      edges.push([a.idx, ap.idx]);
    }
  }
  for (let i = 0; i < storages.length; i++) {
    const nxt = storages[(i + 1) % storages.length];
    if (storages[i] && nxt && storages[i].idx !== nxt.idx && storages[i].it.isolated === nxt.it.isolated) {
      edges.push([storages[i].idx, nxt.idx]);
    }
  }
  for (let i = 0; i < workers.length; i++) {
    for (let j = 0; j < Math.min(2, chunks.length); j++) {
      const targetChunk = chunks[(i + j) % chunks.length];
      if (targetChunk) edges.push([workers[i].idx, targetChunk.idx]);
    }
  }
  return edges;
}

export const TopologyCanvas: React.FC<TopologyCanvasProps> = ({
  nodes,
  partition,
  isSimulation,
  onSelectNode,
}) => {
  const wrapRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const nodesPosRef = useRef<PositionedNode[]>([]);
  const timeRef = useRef<number>(0);

  const [trafficOn, setTrafficOn] = useState(true);
  const [fullscreen, setFullscreen] = useState(false);
  const [viewSeed, setViewSeed] = useState(0);
  const [hoveredName, setHoveredName] = useState<string | null>(null);

  const sortedNodes = useMemo(
    () => [...nodes].sort((a, b) => a.name.localeCompare(b.name)),
    [nodes]
  );

  const hasFault = sortedNodes.some((n) => {
    const s = n.state.toLowerCase();
    return s === 'failed' || s === 'suspect' || s === 'starting';
  });
  const anyCritical = sortedNodes.some((n) => n.state.toLowerCase() === 'failed');

  useEffect(() => {
    if (!fullscreen) return undefined;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setFullscreen(false);
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [fullscreen]);

  useEffect(() => {
    const canvas = canvasRef.current;
    const wrap = wrapRef.current;
    if (!canvas || !wrap) return undefined;

    const ctx = canvas.getContext('2d');
    if (!ctx) return undefined;

    const reducedMotion =
      typeof window !== 'undefined' &&
      typeof window.matchMedia === 'function' &&
      window.matchMedia('(prefers-reduced-motion: reduce)').matches;

    const layoutNodes = (W: number, H: number): PositionedNode[] => {
      const roleGroups: Record<string, NodeInfo[]> = {};
      for (const n of sortedNodes) {
        const r = n.role || 'api';
        (roleGroups[r] = roleGroups[r] || []).push(n);
      }

      const cx = W * 0.5;
      const cy = H * 0.52;
      const maxRx = Math.max(90, W * 0.41);
      const maxRy = Math.max(60, H * 0.36);
      const tilt = -0.16;
      const cosT = Math.cos(tilt);
      const sinT = Math.sin(tilt);

      const positioned: PositionedNode[] = [];
      let globalIdx = 0;

      for (const [role, list] of Object.entries(roleGroups)) {
        const ringIdx = ROLE_ORBIT_INDEX[role] ?? 2;
        const frac = 0.22 + (ringIdx / 5.5) * 0.75;
        const rx = maxRx * frac;
        const ry = maxRy * frac;

        list.forEach((n, idx) => {
          const angle =
            (idx / Math.max(1, list.length)) * Math.PI * 2 +
            ringIdx * 0.55 +
            viewSeed * 0.45;
          const lx = Math.cos(angle) * rx;
          const ly = Math.sin(angle) * ry;
          const px = cx + lx * cosT - ly * sinT;
          const py = cy + lx * sinT + ly * cosT;
          positioned.push({
            node: n,
            x: px,
            y: py,
            baseAngle: angle,
            ringIdx,
            phase: globalIdx * 0.85,
            isolated: isNodeIsolated(n, partition),
          });
          globalIdx += 1;
        });
      }
      return positioned;
    };

    const resize = () => {
      const W = wrap.clientWidth;
      const H = wrap.clientHeight;
      if (!W || !H) return;
      const dpr = window.devicePixelRatio || 1;
      canvas.width = Math.round(W * dpr);
      canvas.height = Math.round(H * dpr);
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      nodesPosRef.current = layoutNodes(W, H);
    };

    resize();
    const ro = new ResizeObserver(() => resize());
    ro.observe(wrap);

    let rafId = 0;
    const drawFrame = () => {
      const W = wrap.clientWidth;
      const H = wrap.clientHeight;
      if (!W || !H) return;

      const t = timeRef.current;
      const items = nodesPosRef.current;
      const edges = buildRelations(items);

      ctx.clearRect(0, 0, W, H);
      ctx.save();

      const driftY = reducedMotion ? 0 : Math.sin(t * 0.4) * 2;
      ctx.translate(0, driftY);

      const cx = W * 0.5;
      const cy = H * 0.52;
      const maxRx = Math.max(90, W * 0.41);
      const maxRy = Math.max(60, H * 0.36);

      const isLight =
        typeof document !== 'undefined' &&
        document.documentElement.dataset.theme === 'light';

      // Tilted elliptical orbit rings (prototype style)
      ctx.strokeStyle = isLight ? 'rgba(113, 68, 216, 0.22)' : 'rgba(155, 112, 255, 0.14)';
      ctx.lineWidth = 1;
      for (let i = 0; i < 6; i++) {
        const frac = 0.22 + (i / 5.5) * 0.75;
        ctx.beginPath();
        ctx.ellipse(cx, cy, maxRx * frac, maxRy * frac, -0.16, 0, Math.PI * 2);
        ctx.stroke();
      }

      // Update live drift positions slightly around base
      const currentCoords = items.map((it) => {
        if (reducedMotion) return { ...it };
        const dx = Math.sin(t * 0.5 + it.phase) * 3.2;
        const dy = Math.cos(t * 0.42 + it.phase) * 2.1;
        return { ...it, x: it.x + dx, y: it.y + dy };
      });

      // Relation edges + animated traffic packets
      edges.forEach(([ai, bi], eIdx) => {
        const a = currentCoords[ai];
        const b = currentCoords[bi];
        if (!a || !b) return;
        const dist = Math.hypot(a.x - b.x, a.y - b.y);
        const alpha = Math.max(0.06, Math.min(0.24, 0.26 * (1 - dist / Math.max(W, 420))));
        ctx.strokeStyle = isLight
          ? `rgba(113, 68, 216, ${alpha.toFixed(3)})`
          : `rgba(155, 112, 255, ${alpha.toFixed(3)})`;
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(a.x, a.y);
        ctx.lineTo(b.x, b.y);
        ctx.stroke();

        if (trafficOn && !reducedMotion && a.node.state === 'healthy' && b.node.state === 'healthy') {
          const p = (t * 0.35 + eIdx * 0.17) % 1;
          const px = a.x + (b.x - a.x) * p;
          const py = a.y + (b.y - a.y) * p;
          ctx.beginPath();
          ctx.arc(px, py, 1.8, 0, Math.PI * 2);
          ctx.fillStyle = isLight ? 'rgba(22, 141, 162, 0.92)' : 'rgba(102, 215, 232, 0.85)';
          ctx.fill();
        }
      });

      // Glowing node dots + crisp monospace labels
      currentCoords.forEach((item) => {
        const color = colorForNode(item.node, item.isolated);
        const isApi = item.node.role === 'api' || item.node.role === 'cache';
        const r = isApi ? 5.2 : 4.2;
        const haloPulse = reducedMotion ? 0 : Math.sin(t * 2.2 + item.phase) * 1.6;

        if (item.isolated) {
          ctx.beginPath();
          ctx.arc(item.x, item.y, r + 8, 0, Math.PI * 2);
          ctx.strokeStyle = 'rgba(155, 112, 255, 0.55)';
          ctx.setLineDash([3, 3]);
          ctx.stroke();
          ctx.setLineDash([]);
        }

        ctx.beginPath();
        ctx.arc(item.x, item.y, r + 4.5 + haloPulse, 0, Math.PI * 2);
        ctx.fillStyle = `${color}2b`;
        ctx.fill();

        ctx.beginPath();
        ctx.arc(item.x, item.y, r, 0, Math.PI * 2);
        ctx.fillStyle = color;
        ctx.shadowColor = color;
        ctx.shadowBlur = 11;
        ctx.fill();
        ctx.shadowBlur = 0;

        ctx.font = '9px "DM Mono", monospace';
        ctx.fillStyle = isLight ? 'rgba(33, 26, 49, 0.86)' : 'rgba(220, 214, 240, 0.82)';
        ctx.textAlign = 'center';
        ctx.fillText(item.node.name, item.x, item.y + r + 12);
      });

      ctx.restore();

      if (!reducedMotion) {
        timeRef.current += 0.018;
        rafId = requestAnimationFrame(drawFrame);
      }
    };

    drawFrame();

    return () => {
      ro.disconnect();
      if (rafId) cancelAnimationFrame(rafId);
    };
  }, [sortedNodes, partition, trafficOn, viewSeed, fullscreen]);

  const handleCanvasClick = (e: React.MouseEvent<HTMLCanvasElement>) => {
    const canvas = canvasRef.current;
    if (!canvas || !nodesPosRef.current.length) return;
    const rect = canvas.getBoundingClientRect();
    const cx = e.clientX - rect.left;
    const cy = e.clientY - rect.top;

    let best: PositionedNode | null = null;
    let bestDist = Infinity;
    for (const item of nodesPosRef.current) {
      const d = Math.hypot(item.x - cx, item.y - cy);
      if (d < bestDist) {
        bestDist = d;
        best = item;
      }
    }
    if (best && bestDist <= 38) {
      onSelectNode(best.node);
    }
  };

  const handleCanvasMove = (e: React.MouseEvent<HTMLCanvasElement>) => {
    const canvas = canvasRef.current;
    if (!canvas || !nodesPosRef.current.length) return;
    const rect = canvas.getBoundingClientRect();
    const cx = e.clientX - rect.left;
    const cy = e.clientY - rect.top;
    let hit: string | null = null;
    for (const item of nodesPosRef.current) {
      if (Math.hypot(item.x - cx, item.y - cy) <= 22) {
        hit = item.node.name;
        break;
      }
    }
    setHoveredName(hit);
  };

  const statusTone = anyCritical ? 'bad' : hasFault || partition.active ? 'warn' : 'ok';
  const statusLabel = anyCritical
    ? 'DEGRADED'
    : partition.active
      ? 'PARTITIONED'
      : hasFault
        ? 'ATTENTION'
        : 'NOMINAL';

  return (
    <section className={`panel map-panel ${fullscreen ? 'fullscreen' : ''}`}>
      <div className="panel-head">
        <div>
          <div className="panel-title">Holographic infrastructure topology</div>
          <div className="panel-kicker">
            LIVE CLUSTER MODEL · {sortedNodes.length} CONTAINERS ·{' '}
            {partition.active ? 'PARTITION ACTIVE' : 'ALL LINKS CONNECTED'}
          </div>
        </div>
        <div className="tool-row" style={{ alignItems: 'center' }}>
          <span className={`status dot ${statusTone}`}>{statusLabel}</span>
          <button
            type="button"
            className="icon-btn"
            id="expandMap"
            title={fullscreen ? 'Exit fullscreen' : 'Fullscreen topology'}
            aria-label={fullscreen ? 'Exit fullscreen' : 'Fullscreen topology'}
            onClick={() => setFullscreen((prev) => !prev)}
          >
            {fullscreen ? '✕' : '⛶'}
          </button>
        </div>
      </div>

      <div className="map-wrap" ref={wrapRef}>
        <canvas
          ref={canvasRef}
          id="infraCanvas"
          style={{ cursor: hoveredName ? 'pointer' : 'default' }}
          onClick={handleCanvasClick}
          onMouseMove={handleCanvasMove}
          onMouseLeave={() => setHoveredName(null)}
        />
        <div className="map-overlay">
          <div className="map-legend">
            <span>
              <i className="legend-dot" style={{ background: '#55d6a1' }} />
              HEALTHY
            </span>
            <span>
              <i className="legend-dot" style={{ background: '#f1b75c' }} />
              WARNING
            </span>
            <span>
              <i className="legend-dot" style={{ background: '#ff647e' }} />
              CRITICAL
            </span>
            <span>
              <i className="legend-dot" style={{ background: '#9b70ff' }} />
              PARTITIONED
            </span>
          </div>
          <div className="map-controls">
            <button
              type="button"
              id="mapReset"
              onClick={() => {
                timeRef.current = 0;
                setViewSeed((s) => s + 1);
              }}
            >
              RESET VIEW
            </button>
            <button
              type="button"
              id="mapPulse"
              onClick={() => setTrafficOn((prev) => !prev)}
            >
              TRAFFIC: {trafficOn ? 'ON' : 'OFF'}
            </button>
          </div>
        </div>
        <div className="map-caption">
          {isSimulation ? 'SIMULATED TOPOLOGY · ' : ''}
          {hoveredName ? `INSPECT ${hoveredName.toUpperCase()} (CLICK)` : 'SELECT A NODE TO INSPECT'}
        </div>
      </div>
    </section>
  );
};
