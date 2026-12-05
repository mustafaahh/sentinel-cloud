import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type {
  AuthSession,
  FsClusterResponse,
  FsFileDetail,
  FsFileSummary,
  ModuleDef,
  SentinelState,
} from '../types/sentinel.js';
import {
  ApiError,
  deleteFsFile,
  downloadFsFileBlob,
  fetchFsCluster,
  fetchFsFileDetail,
  fetchFsFiles,
  restartChunkServers,
  triggerChaosAction,
  uploadFsFile,
} from '../lib/api.js';
import { canOperate } from '../lib/auth.js';
import {
  SAMPLE_FS_CLUSTER,
  SAMPLE_FS_FILES,
  SAMPLE_FS_FILE_DETAIL,
} from '../lib/sampleData.js';
import {
  Badge,
  ModuleStat,
  PageHero,
  Panel,
  ProgressBar,
} from '../components/ui/index.js';

export interface FileSystemPageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

type SortField = 'name' | 'size' | 'modified' | 'access';

function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  const idx = Math.min(units.length - 1, Math.floor(Math.log(bytes) / Math.log(1024)));
  const val = bytes / Math.pow(1024, idx);
  return `${val >= 100 || idx === 0 ? val.toFixed(0) : val.toFixed(1)} ${units[idx]}`;
}

function formatTs(ts?: number | null): string {
  if (!ts) return '—';
  const d = new Date(ts * 1000);
  if (Number.isNaN(d.getTime())) return '—';
  return d.toLocaleString([], { month: 'short', day: '2-digit', hour: '2-digit', minute: '2-digit' });
}

export const FileSystemPage: React.FC<FileSystemPageProps> = ({
  moduleDef,
  session,
  state,
  onNotify,
  onUnauthorized,
}) => {
  const isSim = state.connectionMode === 'simulation';
  const canOp = canOperate(session);

  const [hasLiveData, setHasLiveData] = useState(false);
  const [cluster, setCluster] = useState<FsClusterResponse>(() =>
    isSim
      ? SAMPLE_FS_CLUSTER
      : {
          servers: [],
          alive_count: 0,
          dead_count: 0,
          replication: 3,
          chunk_size_kb: 256,
          chunks: {},
          chunk_replica_counts: {},
          under_replicated_count: 0,
          under_replicated_chunks: [],
        }
  );
  const [files, setFiles] = useState<FsFileSummary[]>(() => (isSim ? SAMPLE_FS_FILES : []));
  const [selectedName, setSelectedName] = useState<string>(isSim ? SAMPLE_FS_FILES[0].name : '');
  const [selectedDetail, setSelectedDetail] = useState<FsFileDetail | null>(() =>
    isSim ? SAMPLE_FS_FILE_DETAIL : null
  );

  const [namespaceFilter, setNamespaceFilter] = useState<string>('__all__');
  const [search, setSearch] = useState('');
  const [sortBy, setSortBy] = useState<SortField>('name');
  const [sortAsc, setSortAsc] = useState(true);
  const [dragOver, setDragOver] = useState(false);
  const [loading, setLoading] = useState(false);
  const [busy, setBusy] = useState(false);
  const [pendingConfirm, setPendingConfirm] = useState<'kill_chunk' | 'corrupt_chunk' | null>(null);

  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const selectedNameRef = useRef<string>(selectedName);
  selectedNameRef.current = selectedName;

  const loadDetail = useCallback(
    async (name: string) => {
      if (!name) {
        setSelectedDetail(null);
        return;
      }
      if (isSim || !session.token) {
        const match = SAMPLE_FS_FILES.find((f) => f.name === name);
        setSelectedDetail(
          match
            ? {
                ...match,
                chunks: SAMPLE_FS_FILE_DETAIL.chunks.slice(0, match.chunk_count),
              }
            : null
        );
        return;
      }
      try {
        const det = await fetchFsFileDetail(session.token, name);
        setSelectedDetail(det);
      } catch {
        setSelectedDetail(null);
      }
    },
    [isSim, session.token]
  );

  const loadAll = useCallback(
    async (showToast = false, quiet = false) => {
      if (isSim || !session.token) {
        setCluster(SAMPLE_FS_CLUSTER);
        setFiles(SAMPLE_FS_FILES);
        setSelectedDetail(SAMPLE_FS_FILE_DETAIL);
        return;
      }
      if (!quiet) setLoading(true);
      try {
        const [clRes, flRes] = await Promise.all([
          fetchFsCluster(session.token),
          fetchFsFiles(session.token),
        ]);
        setCluster(clRes);
        const list = flRes.files ?? [];
        setFiles(list);
        setHasLiveData(true);

        const curSel = selectedNameRef.current;
        const nextSel =
          curSel && list.some((f) => f.name === curSel)
            ? curSel
            : list[0]?.name || '';
        setSelectedName(nextSel);
        if (nextSel) {
          await loadDetail(nextSel);
        } else {
          setSelectedDetail(null);
        }
        if (showToast) {
          onNotify('File system refreshed', 'Namespace and chunk server health updated.', 'green');
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) {
          onUnauthorized();
          return;
        }
        if (showToast) {
          onNotify('FS refresh failed', err instanceof Error ? err.message : 'Unable to reach FS Master', 'red');
        }
      } finally {
        if (!quiet) setLoading(false);
      }
    },
    [isSim, session.token, loadDetail, onNotify, onUnauthorized]
  );

  useEffect(() => {
    void loadAll(false);
    if (isSim || !session.token) return undefined;
    const timer = setInterval(() => {
      void loadAll(false, true);
    }, 3000);
    return () => clearInterval(timer);
  }, [loadAll, isSim, session.token]);

  const namespaces = useMemo(() => {
    const dirs = new Set<string>();
    for (const f of files) {
      const idx = f.name.indexOf('/');
      if (idx > 0) {
        dirs.add(f.name.slice(0, idx));
      }
    }
    return Array.from(dirs).sort();
  }, [files]);

  const underReplicatedFiles = useMemo(() => {
    const set = new Set<string>();
    for (const cid of cluster.under_replicated_chunks ?? []) {
      const info = cluster.chunks?.[cid];
      if (info?.file_name) set.add(info.file_name);
    }
    return set;
  }, [cluster]);

  const visibleFiles = useMemo(() => {
    const q = search.trim().toLowerCase();
    const list = files.filter((f) => {
      if (namespaceFilter === '__under__' && !underReplicatedFiles.has(f.name)) return false;
      if (
        namespaceFilter !== '__all__' &&
        namespaceFilter !== '__under__' &&
        !f.name.startsWith(`${namespaceFilter}/`)
      ) {
        return false;
      }
      if (q && !f.name.toLowerCase().includes(q)) return false;
      return true;
    });
    const dir = sortAsc ? 1 : -1;
    list.sort((a, b) => {
      if (sortBy === 'size') return (a.size_bytes - b.size_bytes) * dir;
      if (sortBy === 'modified') return ((a.committed_at ?? a.created_at) - (b.committed_at ?? b.created_at)) * dir;
      if (sortBy === 'access') return a.status.localeCompare(b.status) * dir;
      return a.name.localeCompare(b.name) * dir;
    });
    return list;
  }, [files, namespaceFilter, underReplicatedFiles, search, sortBy, sortAsc]);

  const toggleSort = (col: SortField) => {
    if (sortBy === col) setSortAsc((p) => !p);
    else {
      setSortBy(col);
      setSortAsc(col === 'name');
    }
  };

  const handleUpload = async (file: File) => {
    if (!canOp || isSim || !session.token) {
      onNotify('Upload unavailable', 'Uploading files requires an operator session and live controller.', 'amber');
      return;
    }
    setBusy(true);
    try {
      const prefix =
        namespaceFilter !== '__all__' && namespaceFilter !== '__under__'
          ? `${namespaceFilter}/`
          : '';
      const targetName = `${prefix}${file.name}`;
      await uploadFsFile(session.token, file, targetName);
      onNotify('File uploaded', `${targetName} (${formatBytes(file.size)}) replicated to Sentinel FS.`, 'green');
      setSelectedName(targetName);
      await loadAll(false);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Upload failed', err instanceof Error ? err.message : 'FS upload failed', 'red');
    } finally {
      setBusy(false);
    }
  };

  const handleDownload = async (name: string) => {
    if (isSim || !session.token) {
      onNotify('Simulation mode', 'File download requires a live controller connection.', 'amber');
      return;
    }
    setBusy(true);
    try {
      const { blob, sha256 } = await downloadFsFileBlob(session.token, name);
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = name.split('/').pop() || 'sentinel-file';
      a.click();
      URL.revokeObjectURL(url);
      onNotify(
        'Download verified',
        `${name} downloaded${sha256 ? ` (SHA-256 ${sha256.slice(0, 12)}…)` : ''}.`,
        'green'
      );
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Download failed', err instanceof Error ? err.message : 'Unable to download', 'red');
    } finally {
      setBusy(false);
    }
  };

  const handleDelete = async (name: string) => {
    if (!canOp || isSim || !session.token) return;
    setBusy(true);
    try {
      await deleteFsFile(session.token, name);
      onNotify('File deleted', `${name} removed from FS namespace.`, 'amber');
      await loadAll(false);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Delete failed', err instanceof Error ? err.message : 'Unable to delete file', 'red');
    } finally {
      setBusy(false);
    }
  };

  const handleChunkChaos = async (action: 'kill_chunk' | 'corrupt_chunk') => {
    if (!canOp || isSim || !session.token) return;
    setBusy(true);
    setPendingConfirm(null);
    try {
      const res = await triggerChaosAction(session.token, action, {});
      onNotify(
        action === 'kill_chunk' ? 'Chunk server stopped' : 'Chunk corrupted',
        `${action} applied${res.node ? ` on ${String(res.node)}` : ''}.`,
        'amber'
      );
      await loadAll(false);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Action failed', err instanceof Error ? err.message : 'Chunk fault failed', 'red');
    } finally {
      setBusy(false);
    }
  };

  const handleRestartServers = async () => {
    if (!canOp || isSim || !session.token) return;
    setBusy(true);
    try {
      const res = await restartChunkServers(session.token);
      const restarted = Array.isArray(res.restarted) ? res.restarted : [];
      onNotify(
        'Chunk servers restarted',
        restarted.length > 0 ? `Started: ${restarted.join(', ')}` : 'All chunk servers are already running.',
        'green'
      );
      await loadAll(false);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) {
        onUnauthorized();
        return;
      }
      onNotify('Restart failed', err instanceof Error ? err.message : 'Failed to restart chunk servers', 'red');
    } finally {
      setBusy(false);
    }
  };

  const totalNamespaceBytes = useMemo(
    () => files.reduce((acc, f) => acc + Number(f.size_bytes ?? 0), 0),
    [files]
  );
  const totalChunksCount = Object.keys(cluster.chunks ?? {}).length;
  const underRepCount = cluster.under_replicated_count ?? 0;
  const repairPct =
    totalChunksCount > 0
      ? Math.max(0, Math.min(100, ((totalChunksCount - underRepCount) / totalChunksCount) * 100))
      : 100;
  const underRepSet = useMemo(
    () => new Set(cluster.under_replicated_chunks ?? []),
    [cluster.under_replicated_chunks]
  );

  // Build per-server chunk list
  const chunksByServer = useMemo(() => {
    const map: Record<string, Array<{ chunkId: string; actual: number; planned: number; underRep: boolean }>> = {};
    for (const [cid, info] of Object.entries(cluster.chunks ?? {})) {
      const holders = info.actual_servers ?? [];
      for (const srv of holders) {
        (map[srv] = map[srv] || []).push({
          chunkId: cid,
          actual: info.actual_replicas,
          planned: cluster.replication || 3,
          underRep: underRepSet.has(cid) || info.actual_replicas < (cluster.replication || 3),
        });
      }
    }
    return map;
  }, [cluster.chunks, cluster.replication, underRepSet]);

  return (
    <div>
      <PageHero
        eyebrow="SENTINEL / MODULE 02 · INFRASTRUCTURE"
        title="Distributed File System"
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        onRefresh={() => void loadAll(true)}
        refreshing={loading}
        primaryLabel="＋ Upload file"
        primaryHidden={!canOp}
        onPrimaryAction={() => fileInputRef.current?.click()}
        badgeText={isSim ? 'SIMULATED' : undefined}
      />

      <input
        ref={fileInputRef}
        type="file"
        style={{ display: 'none' }}
        aria-label="Upload file to Sentinel FS"
        onChange={(e) => {
          const f = e.target.files?.[0];
          if (f) void handleUpload(f);
          e.target.value = '';
        }}
      />

      {/* KPI Trio */}
      <div className="kpi-trio">
        <ModuleStat
          label="Files indexed"
          value={!isSim && !hasLiveData ? '—' : files.length}
          detail={!isSim && !hasLiveData ? 'Loading FS Master...' : `${totalChunksCount} chunks (${cluster.chunk_size_kb} KB block)`}
        />
        <ModuleStat
          label="Namespace size"
          value={!isSim && !hasLiveData ? '—' : formatBytes(totalNamespaceBytes)}
          detail={`${cluster.replication}x zone-aware replication`}
        />
        <ModuleStat
          label="Data nodes"
          value={!isSim && !hasLiveData ? '—' : `${cluster.alive_count}/${cluster.servers.length}`}
          detail={!isSim && !hasLiveData ? 'Checking chunk servers...' : `${cluster.dead_count} dead · ${underRepCount} under-replicated chunks`}
        />
      </div>

      {/* Three-Pane File Manager */}
      <section className="panel" style={{ marginTop: 14 }}>
        <div className="file-manager">
          <aside className="file-tree">
            <div className="tree-label">NAMESPACE</div>
            <button
              type="button"
              className={`tree-item ${namespaceFilter === '__all__' ? 'active' : ''}`}
              onClick={() => setNamespaceFilter('__all__')}
            >
              ⌂ &nbsp; Root ({files.length})
            </button>
            {namespaces.map((ns) => (
              <button
                key={ns}
                type="button"
                className={`tree-item ${namespaceFilter === ns ? 'active' : ''}`}
                onClick={() => setNamespaceFilter(ns)}
              >
                ▸ &nbsp; {ns}/
              </button>
            ))}
            <div className="tree-label" style={{ marginTop: 20 }}>
              QUICK VIEWS
            </div>
            <button
              type="button"
              className={`tree-item ${namespaceFilter === '__under__' ? 'active' : ''}`}
              onClick={() => setNamespaceFilter('__under__')}
            >
              ⚠ &nbsp; Under-replicated ({underReplicatedFiles.size})
            </button>
          </aside>

          <div className="file-center">
            <div className="file-toolbar">
              <div>
                <strong style={{ fontSize: 11 }}>
                  {namespaceFilter === '__all__'
                    ? '/'
                    : namespaceFilter === '__under__'
                      ? 'Under-replicated'
                      : `/${namespaceFilter}`}
                </strong>
                <div className="muted" style={{ fontSize: 9 }}>
                  {visibleFiles.length} objects · {formatBytes(visibleFiles.reduce((a, b) => a + b.size_bytes, 0))}
                </div>
              </div>
              <div style={{ display: 'flex', gap: 8, alignItems: 'center', flexWrap: 'wrap' }}>
                <input
                  className="field"
                  style={{ width: 155, padding: '6px 9px', fontSize: 10 }}
                  placeholder="Search files..."
                  value={search}
                  onChange={(e) => setSearch(e.target.value)}
                />
                {selectedDetail && (
                  <button
                    type="button"
                    className="secondary-btn"
                    style={{ padding: '6px 10px', fontSize: 10 }}
                    disabled={busy || isSim}
                    onClick={() => void handleDownload(selectedDetail.name)}
                  >
                    Download
                  </button>
                )}
              </div>
            </div>

            {canOp && (
              <div
                className={`dropzone ${dragOver ? 'active' : ''}`}
                onDragOver={(e) => {
                  e.preventDefault();
                  setDragOver(true);
                }}
                onDragLeave={() => setDragOver(false)}
                onDrop={(e) => {
                  e.preventDefault();
                  setDragOver(false);
                  const f = e.dataTransfer.files?.[0];
                  if (f) void handleUpload(f);
                }}
                onClick={() => fileInputRef.current?.click()}
                role="button"
                tabIndex={0}
                onKeyDown={(e) => {
                  if (e.key === 'Enter' || e.key === ' ') fileInputRef.current?.click();
                }}
              >
                <span className="mono small">
                  {busy
                    ? 'Replicating upload across 3 zones...'
                    : 'Drop a file here or click to upload to Sentinel FS'}
                </span>
              </div>
            )}

            <div className="file-row header">
              <button type="button" className="sort-th" onClick={() => toggleSort('name')}>
                Name {sortBy === 'name' ? (sortAsc ? '↑' : '↓') : ''}
              </button>
              <button type="button" className="sort-th" onClick={() => toggleSort('size')}>
                Size {sortBy === 'size' ? (sortAsc ? '↑' : '↓') : ''}
              </button>
              <button type="button" className="sort-th" onClick={() => toggleSort('modified')}>
                Modified {sortBy === 'modified' ? (sortAsc ? '↑' : '↓') : ''}
              </button>
              <button type="button" className="sort-th" onClick={() => toggleSort('access')}>
                Access {sortBy === 'access' ? (sortAsc ? '↑' : '↓') : ''}
              </button>
            </div>

            {visibleFiles.length === 0 ? (
              <div className="empty-note">No files in this view. Upload a file above to store it across chunk servers.</div>
            ) : (
              visibleFiles.map((f) => {
                const isSel = f.name === selectedName;
                const isDegraded = underReplicatedFiles.has(f.name);
                return (
                  <div
                    key={f.name}
                    className={`file-row ${isSel ? 'selected' : ''}`}
                    onClick={() => {
                      setSelectedName(f.name);
                      void loadDetail(f.name);
                    }}
                  >
                    <span className="mono" style={{ overflow: 'hidden', textOverflow: 'ellipsis' }}>
                      ▧ &nbsp; <b>{f.name}</b>
                    </span>
                    <span className="mono">{formatBytes(f.size_bytes)}</span>
                    <span className="small muted">{formatTs(f.committed_at ?? f.created_at)}</span>
                    <span>
                      <Badge tone={isDegraded ? 'warn' : f.status === 'complete' ? 'ok' : 'warn'}>
                        {isDegraded ? 'degraded' : `${cluster.replication}x · ${f.status}`}
                      </Badge>
                    </span>
                  </div>
                );
              })
            )}
          </div>

          <aside className="file-preview">
            <div className="file-icon">▧</div>
            {selectedDetail ? (
              <>
                <strong style={{ fontSize: 11, wordBreak: 'break-word' }}>
                  {selectedDetail.name}
                </strong>
                <p className="muted" style={{ fontSize: 9, margin: '4px 0 10px' }}>
                  {selectedDetail.chunk_count} chunk(s) · {formatBytes(selectedDetail.chunk_size_bytes)} block
                </p>
                <div className="divider" />
                <div className="health-row">
                  <span className="muted small">Size</span>
                  <b className="mono small">{formatBytes(selectedDetail.size_bytes)}</b>
                </div>
                <div className="health-row">
                  <span className="muted small">Status</span>
                  <Badge tone={selectedDetail.status === 'complete' ? 'ok' : 'warn'}>
                    {selectedDetail.status}
                  </Badge>
                </div>
                <div className="health-row">
                  <span className="muted small">Committed</span>
                  <b className="small">{formatTs(selectedDetail.committed_at ?? selectedDetail.created_at)}</b>
                </div>
                <div className="health-row">
                  <span className="muted small">Version</span>
                  <b className="mono small">
                    {selectedDetail.status === 'complete' ? 'v1 (immutable)' : 'v0 (pending)'}
                  </b>
                </div>
                <div className="health-row">
                  <span className="muted small">Checksum</span>
                  <b className="mono small">
                    {selectedDetail.chunks?.[0]?.sha256
                      ? `${selectedDetail.chunks[0].sha256.slice(0, 10)}…`
                      : 'verified'}
                  </b>
                </div>

                <div className="divider" />
                <div className="small muted" style={{ marginBottom: 6 }}>
                  Replica placement ({selectedDetail.chunks?.length ?? 0} chunks)
                </div>
                <div className="chunk-placement-list">
                  {(selectedDetail.chunks ?? []).slice(0, 6).map((ch) => {
                    const liveInfo = cluster.chunks?.[ch.chunk_id];
                    const holders = liveInfo?.actual_servers ?? ch.locations;
                    return (
                      <div className="chunk-placement-item" key={ch.chunk_id}>
                        <div className="mono" style={{ fontSize: 9 }}>
                          #{ch.index} · {formatBytes(ch.size_bytes)}
                        </div>
                        <div className="mono small muted" style={{ fontSize: 8 }}>
                          {holders.join(', ') || 'unplaced'}
                        </div>
                      </div>
                    );
                  })}
                </div>

                <div style={{ display: 'grid', gap: 6, marginTop: 14 }}>
                  <button
                    type="button"
                    className="primary-btn"
                    disabled={busy || isSim}
                    onClick={() => void handleDownload(selectedDetail.name)}
                  >
                    Download verified
                  </button>
                  {canOp && (
                    <button
                      type="button"
                      className="secondary-btn"
                      disabled={busy || isSim}
                      onClick={() => void handleDelete(selectedDetail.name)}
                    >
                      Delete file
                    </button>
                  )}
                </div>
              </>
            ) : (
              <div className="small muted">Select a file in the namespace table to inspect its chunks and checksums.</div>
            )}
          </aside>
        </div>
      </section>

      {/* Chunk Server Grid & Repair Controls */}
      <div className="module-section-title">
        <h3>Chunk Server Grid &amp; Self-Repair</h3>
        <span>
          {cluster.alive_count}/{cluster.servers.length} ALIVE · {underRepCount} UNDER-REPLICATED
        </span>
      </div>

      <Panel
        title="Replication & Recovery Controls"
        subtitle="CHUNKS PULSE AMBER WHILE UNDER-REPLICATED; BACKGROUND REPAIR RE-REPLICATES TO 3 ZONES"
        headerRight={
          <Badge tone={underRepCount > 0 ? 'warn' : 'ok'}>
            {underRepCount > 0 ? `${underRepCount} REPAIRING` : '100% REPLICATED'}
          </Badge>
        }
      >
        <ProgressBar
          label="Cluster replication health"
          value={repairPct}
          valueText={`${repairPct.toFixed(0)}%`}
          meta={`${totalChunksCount - underRepCount}/${totalChunksCount} chunks at ${cluster.replication}x replication`}
          tone={underRepCount > 0 ? 'amber' : 'green'}
        />

        {canOp && (
          <>
            <div className="module-actions" style={{ marginTop: 14 }}>
              <button
                type="button"
                className="secondary-btn"
                disabled={busy || isSim}
                onClick={() => setPendingConfirm('kill_chunk')}
              >
                Stop chunk server
              </button>
              <button
                type="button"
                className="secondary-btn"
                disabled={busy || isSim}
                onClick={() => setPendingConfirm('corrupt_chunk')}
              >
                Corrupt a chunk
              </button>
              <button
                type="button"
                className="primary-btn"
                disabled={busy || isSim}
                onClick={() => void handleRestartServers()}
              >
                Restart servers
              </button>
            </div>

            {pendingConfirm && (
              <div className="confirm-strip" style={{ marginTop: 12 }} role="alert">
                <div>
                  <strong>
                    Confirm: {pendingConfirm === 'kill_chunk' ? 'Stop a chunk server' : 'Corrupt a chunk'}
                  </strong>
                  <div className="small muted">
                    {pendingConfirm === 'kill_chunk'
                      ? 'Stops one alive chunk server container; FS Master will detect under-replicated chunks.'
                      : 'Flips bytes in one chunk file on disk; scrubber will quarantine and repair it.'}
                  </div>
                </div>
                <div style={{ display: 'flex', gap: 6 }}>
                  <button
                    type="button"
                    className="primary-btn"
                    disabled={busy}
                    onClick={() => void handleChunkChaos(pendingConfirm)}
                  >
                    Confirm
                  </button>
                  <button
                    type="button"
                    className="secondary-btn"
                    disabled={busy}
                    onClick={() => setPendingConfirm(null)}
                  >
                    Cancel
                  </button>
                </div>
              </div>
            )}
          </>
        )}

        <div className="chunk-grid" style={{ marginTop: 16 }}>
          {cluster.servers.map((srv) => {
            const chunks = chunksByServer[srv.server] ?? [];
            const isAlive = srv.state === 'alive';
            return (
              <div className={`chunk-server-card ${isAlive ? '' : 'dead'}`} key={srv.server}>
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8 }}>
                  <div>
                    <strong style={{ fontSize: 11 }}>{srv.server}</strong>
                    <div className="small muted mono">
                      {srv.zone} · {formatBytes(srv.used_bytes)}
                    </div>
                  </div>
                  <Badge tone={isAlive ? 'ok' : 'bad'}>{srv.state}</Badge>
                </div>
                <div className="chunk-squares" aria-label={`Chunks on ${srv.server}`}>
                  {chunks.length === 0 ? (
                    <span className="small muted">0 chunks</span>
                  ) : (
                    chunks.slice(0, 36).map((c) => (
                      <span
                        key={c.chunkId}
                        className={`chunk-sq ${c.underRep ? 'under-rep' : 'healthy'}`}
                        title={`${c.chunkId} (${c.actual}/${c.planned} replicas)`}
                      />
                    ))
                  )}
                </div>
              </div>
            );
          })}
        </div>
      </Panel>
    </div>
  );
};
