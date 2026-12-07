import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { AuthSession, ModuleDef, SentinelState } from '../types/sentinel.js';
import type { AppReleaseRecord, HostedAppRecord, PublicLanAddress, SampleSiteInfo } from '../types/p39.js';
import { ApiError } from '../lib/api.js';
import {
  deleteHostedApp,
  deployHostedApp,
  fetchAppReleases,
  fetchAppSamples,
  fetchHostedApps,
  fetchLanAddress,
  killAppReplica,
  rollbackHostedApp,
  scaleHostedApp,
  setHostedAppAutoscale,
} from '../lib/p39Api.js';
import {
  SAMPLE_APP_RELEASES,
  SAMPLE_APP_SAMPLES,
  SAMPLE_HOSTED_APPS,
  SAMPLE_LAN_ADDRESS,
} from '../lib/p39SampleData.js';
import { canOperate } from '../lib/auth.js';
import {
  Badge,
  EmptyState,
  ModuleStat,
  PageHero,
  Panel,
  ProgressBar,
  Stepper,
  Table,
} from '../components/ui/index.js';
import type { StepItem } from '../components/ui/Stepper.js';
import { HostedAppCard } from '../components/deploy/HostedAppCard.js';

export interface DeployPageProps {
  moduleDef: ModuleDef;
  session: AuthSession;
  state: SentinelState;
  onNotify: (title: string, message: string, tone?: 'violet' | 'green' | 'amber' | 'red') => void;
  onUnauthorized: () => void;
}

type SourceKind = 'sample' | 'zip' | 'image';
type ProjectType = 'static' | 'auto_detect';

const PIPELINE_NAMES = ['Validate', 'Package', 'Deploy', 'Route', 'Live'];

export const DeployPage: React.FC<DeployPageProps> = ({
  moduleDef,
  session,
  state,
  onNotify,
  onUnauthorized,
}) => {
  const isSim = state.connectionMode === 'simulation';
  const canOp = canOperate(session);
  const formRef = useRef<HTMLFormElement | null>(null);

  const [loading, setLoading] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [apps, setApps] = useState<HostedAppRecord[]>(() => (isSim ? SAMPLE_HOSTED_APPS : []));
  const [samples, setSamples] = useState<SampleSiteInfo[]>(() => (isSim ? SAMPLE_APP_SAMPLES : []));
  const [releases, setReleases] = useState<AppReleaseRecord[]>(() => (isSim ? SAMPLE_APP_RELEASES : []));
  const [lanInfo, setLanInfo] = useState<PublicLanAddress>(SAMPLE_LAN_ADDRESS);

  const [appName, setAppName] = useState('my-site');
  const [sourceKind, setSourceKind] = useState<SourceKind>('sample');
  const [projectType, setProjectType] = useState<ProjectType>('static');
  const [selectedSample, setSelectedSample] = useState('hello');
  const [zipFile, setZipFile] = useState<File | null>(null);
  const [customImage, setCustomImage] = useState('nginx:alpine');
  const [replicas, setReplicas] = useState(3);
  const [autoscale, setAutoscale] = useState(false);

  const isFullStackZip = sourceKind === 'zip' && projectType === 'auto_detect';
  const effectiveReplicas = isFullStackZip ? 1 : replicas;
  const effectiveAutoscale = isFullStackZip ? false : autoscale;

  const [deployStage, setDeployStage] = useState<number>(isSim ? 5 : 0);
  const [deployProgress, setDeployProgress] = useState<number>(isSim ? 100 : 0);
  const [deploying, setDeploying] = useState(false);
  const deployingRef = useRef(false);
  deployingRef.current = deploying;
  const [busyAction, setBusyAction] = useState<string | null>(null);

  const loadAll = useCallback(
    async (showToast = false, quiet = false) => {
      if (isSim || !session.token) {
        setLoadError(null);
        setApps(SAMPLE_HOSTED_APPS);
        setSamples(SAMPLE_APP_SAMPLES);
        setReleases(SAMPLE_APP_RELEASES);
        setLanInfo(SAMPLE_LAN_ADDRESS);
        setDeployStage(5);
        setDeployProgress(100);
        return;
      }
      if (!quiet) setLoading(true);
      try {
        const [appsRes, samplesRes, relRes, lanRes] = await Promise.all([
          fetchHostedApps(session.token),
          fetchAppSamples(session.token),
          fetchAppReleases(session.token),
          fetchLanAddress(),
        ]);
        const nextApps = Array.isArray(appsRes) ? appsRes : [];
        const nextSamples = samplesRes.samples ?? [];
        const nextReleases = relRes.releases ?? [];
        setLoadError(null);
        setApps(nextApps);
        setSamples(nextSamples);
        setReleases(nextReleases);
        setLanInfo(lanRes);
        if (nextSamples.length > 0) {
          setSelectedSample((cur) => (nextSamples.some((s) => s.name === cur) ? cur : nextSamples[0].name));
        }
        if (!deployingRef.current) {
          setDeployStage(nextApps.length > 0 ? 5 : 0);
          setDeployProgress(nextApps.length > 0 ? 100 : 0);
        }
        if (showToast) {
          onNotify('Deployments refreshed', `${nextApps.length} hosted apps and ${nextReleases.length} releases loaded.`, 'green');
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
        const msg = err instanceof Error ? err.message : 'Error loading hosted apps from controller';
        setLoadError(msg);
        if (showToast) {
          onNotify('Load failed', msg, 'red');
        }
      } finally {
        if (!quiet) setLoading(false);
      }
    },
    [isSim, session.token, onNotify, onUnauthorized]
  );

  useEffect(() => {
    void loadAll(false);
    const t = setInterval(() => void loadAll(false, true), 4500);
    return () => clearInterval(t);
  }, [loadAll]);

  const pipelineSteps: StepItem[] = useMemo(() => {
    const pkgCaption =
      sourceKind === 'zip'
        ? projectType === 'auto_detect'
          ? 'Auto-detect build'
          : 'Zip static build'
        : sourceKind === 'image'
          ? customImage
          : `${selectedSample} site`;
    const captions = ['Schema & limits', pkgCaption, `${effectiveReplicas}x replica${effectiveReplicas === 1 ? '' : 's'}`, 'Nginx gateway', 'Healthy URL'];
    return PIPELINE_NAMES.map((label, idx) => {
      const status: StepItem['status'] =
        deployStage > idx ? 'done' : deployStage === idx && deploying ? 'active' : 'pending';
      return { label, caption: captions[idx], status };
    });
  }, [deployStage, deploying, sourceKind, projectType, customImage, selectedSample, effectiveReplicas]);

  const handleDeploy = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!canOp || deploying) return;
    const cleanName = appName.trim().toLowerCase();
    if (!/^[a-z][a-z0-9-]{2,20}$/.test(cleanName)) {
      onNotify('Invalid name', 'Use 3-21 lowercase letters, digits, or hyphens starting with a letter.', 'amber');
      return;
    }
    if (sourceKind === 'zip' && !zipFile) {
      onNotify('Missing zip archive', 'Select a .zip file to upload your project.', 'amber');
      return;
    }

    setDeploying(true);
    setDeployStage(0);
    setDeployProgress(15);
    const stepTimer = setInterval(() => {
      setDeployStage((s) => (s < 3 ? s + 1 : s));
      setDeployProgress((p) => (p < 82 ? p + 18 : p));
    }, 650);

    try {
      if (isSim || !session.token) {
        await new Promise((r) => setTimeout(r, 700));
        const simPort = isFullStackZip ? 8000 : 80;
        const simStack = isFullStackZip ? 'python' : sourceKind === 'image' ? 'image' : 'static';
        const fakeApp: HostedAppRecord = {
          name: cleanName,
          replicas: effectiveReplicas,
          desired_replicas: effectiveReplicas,
          healthy_replicas: effectiveReplicas,
          source: sourceKind === 'image' ? 'image' : 'zip',
          stack: simStack,
          port: simPort,
          deploy_type: sourceKind === 'zip' ? projectType : 'static',
          mem_limit_mb: isFullStackZip ? 512 : 64,
          cpu_limit: isFullStackZip ? 0.5 : 0.25,
          image: sourceKind === 'image' ? customImage : `sentinel-app-${cleanName}`,
          created_at: new Date().toISOString(),
          autoscale: effectiveAutoscale,
          version: 1,
          sample: sourceKind === 'sample' ? selectedSample : null,
          url: `http://localhost:8080/apps/${cleanName}/`,
          host_url: `http://${cleanName}.localhost:8080`,
          path_url: `http://localhost:8080/apps/${cleanName}/`,
          containers: Array.from({ length: effectiveReplicas }, (_, i) => ({
            name: `app-${cleanName}-${i + 1}`,
            zone: ['zone-a', 'zone-b', 'zone-c'][i % 3],
            state: 'healthy',
            last_latency_ms: 2.3,
          })),
        };
        setApps((prev) => [fakeApp, ...prev.filter((a) => a.name !== cleanName)]);
        setReleases((prev) => [
          {
            id: `rel-sim-${Date.now()}`,
            app_name: cleanName,
            version: 1,
            action: 'deploy',
            source: sourceKind,
            stack: simStack,
            port: simPort,
            deploy_type: sourceKind === 'zip' ? projectType : 'static',
            image: fakeApp.image,
            replicas: effectiveReplicas,
            status: 'success',
            timestamp: new Date().toISOString(),
            ts_epoch: Date.now() / 1000,
            sample: fakeApp.sample,
            note: `Simulated deploy (${isFullStackZip ? 'auto_detect' : sourceKind})`,
          },
          ...prev,
        ]);
        setDeployStage(5);
        setDeployProgress(100);
        onNotify('App deployed (simulated)', `${cleanName} live with ${effectiveReplicas} replica${effectiveReplicas === 1 ? '' : 's'}.`, 'green');
        return;
      }

      const created = await deployHostedApp(session.token, {
        name: cleanName,
        replicas: effectiveReplicas,
        autoscale: effectiveAutoscale,
        sample: sourceKind === 'sample' ? selectedSample : undefined,
        zipFile: sourceKind === 'zip' ? zipFile : undefined,
        image: sourceKind === 'image' ? customImage : undefined,
        type: sourceKind === 'zip' ? projectType : undefined,
      });
      setDeployStage(5);
      setDeployProgress(100);
      onNotify('App deployed', `${created.name} v${created.version} is live at ${created.path_url}`, 'green');
      setZipFile(null);
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      setDeployStage(0);
      setDeployProgress(0);
      onNotify('Deploy failed', err instanceof Error ? err.message : 'Deployment error', 'red');
    } finally {
      clearInterval(stepTimer);
      setDeploying(false);
    }
  };

  const handleKillReplica = async (name: string) => {
    if (!canOp) return;
    setBusyAction(`kill:${name}`);
    try {
      if (isSim || !session.token) {
        onNotify('Replica killed (simulated)', `Stopped 1 replica of ${name}; self-healing replacing it.`, 'amber');
        return;
      }
      const res = await killAppReplica(session.token, name);
      onNotify('Replica stopped', `${res.replica} killed; Sentinel self-healing triggered.`, 'amber');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Kill failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const handleScale = async (name: string, target: number) => {
    if (!canOp) return;
    setBusyAction(`scale:${name}`);
    try {
      if (isSim || !session.token) {
        setApps((prev) =>
          prev.map((a) =>
            a.name === name ? { ...a, replicas: target, desired_replicas: target, healthy_replicas: target, version: a.version + 1 } : a
          )
        );
        onNotify('Scaled (simulated)', `${name} scaled to ${target} replicas.`, 'green');
        return;
      }
      const res = await scaleHostedApp(session.token, name, target);
      onNotify('App scaled', `${name} -> ${res.desired_replicas} replicas (v${res.version}).`, 'green');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Scale failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const handleDelete = async (name: string) => {
    if (!canOp) return;
    setBusyAction(`delete:${name}`);
    try {
      if (isSim || !session.token) {
        setApps((prev) => prev.filter((a) => a.name !== name));
        onNotify('Deleted (simulated)', `${name} removed.`, 'amber');
        return;
      }
      await deleteHostedApp(session.token, name);
      onNotify('App deleted', `Removed ${name} containers and Gateway route.`, 'green');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Delete failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const handleToggleAutoscale = async (name: string, nextVal: boolean) => {
    if (!canOp) return;
    setBusyAction(`autoscale:${name}`);
    try {
      if (isSim || !session.token) {
        setApps((prev) => prev.map((a) => (a.name === name ? { ...a, autoscale: nextVal } : a)));
        onNotify('Autoscale updated', `${name} autoscale ${nextVal ? 'enabled' : 'disabled'}.`, 'violet');
        return;
      }
      await setHostedAppAutoscale(session.token, name, nextVal);
      onNotify('Autoscale updated', `${name} autoscale ${nextVal ? 'enabled' : 'disabled'}.`, 'green');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Autoscale failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const handleRollback = async (rel: AppReleaseRecord) => {
    if (!canOp) return;
    setBusyAction(`rollback:${rel.id}`);
    try {
      if (isSim || !session.token) {
        onNotify('Rollback (simulated)', `Rolled back ${rel.app_name} to v${rel.version}.`, 'green');
        return;
      }
      const res = await rollbackHostedApp(session.token, rel.app_name, { release_id: rel.id });
      onNotify('Rollback complete', `${rel.app_name} restored to v${rel.version} (now v${res.version}).`, 'green');
      await loadAll(false, true);
    } catch (err) {
      if (err instanceof ApiError && err.isUnauthorized) return onUnauthorized();
      onNotify('Rollback failed', err instanceof Error ? err.message : 'Error', 'red');
    } finally {
      setBusyAction(null);
    }
  };

  const copyUrl = async (url: string) => {
    try {
      await navigator.clipboard.writeText(url);
      onNotify('Copied public link', url, 'green');
    } catch {
      onNotify('Public link', url, 'violet');
    }
  };

  const totalDesired = apps.reduce((s, a) => s + a.desired_replicas, 0);
  const totalHealthy = apps.reduce((s, a) => s + a.healthy_replicas, 0);
  const autoApps = apps.filter((a) => a.autoscale).length;
  const activeAppsMap = useMemo(() => new Map(apps.map((a) => [a.name, a])), [apps]);

  return (
    <div>
      <PageHero
        eyebrow={moduleDef.kicker}
        title="Release Control"
        description={moduleDef.desc}
        watermark={moduleDef.icon}
        onRefresh={() => void loadAll(true)}
        refreshing={loading}
        primaryLabel="Deploy app"
        primaryHidden={!canOp}
        onPrimaryAction={() => formRef.current?.scrollIntoView({ behavior: 'smooth', block: 'center' })}
        badgeText={isSim ? 'SIMULATED' : undefined}
      />

      {loadError && !isSim && (
        <div className="zero-loss-banner bad" role="alert" style={{ marginBottom: 14 }}>
          <strong>⚠ Unable to load live hosting data</strong>
          <span>{loadError}</span>
        </div>
      )}

      <div className="kpi-trio">
        <ModuleStat
          label="Hosted apps"
          value={apps.length}
          detail={`${apps.filter((a) => a.healthy_replicas >= a.desired_replicas).length} healthy · max 5`}
        />
        <ModuleStat
          label="Active replicas"
          value={`${totalHealthy}/${totalDesired}`}
          detail="Zone-spread · 64M static / 512M full-stack"
        />
        <ModuleStat
          label="Releases recorded"
          value={releases.length}
          detail={`${autoApps} app${autoApps === 1 ? '' : 's'} with autoscale ON`}
        />
      </div>

      <Panel
        title="Release pipeline"
        subtitle="VALIDATE · PACKAGE · SPREAD REPLICAS · GATEWAY ROUTE · LIVE"
        badge={deploying ? 'DEPLOYING' : deployStage === 5 ? 'READY / LIVE' : 'IDLE'}
      >
        <Stepper steps={pipelineSteps} />
        <div style={{ marginTop: 14 }}>
          <ProgressBar
            label={deploying ? `Deploying ${appName} across edge zones...` : 'Pipeline readiness'}
            value={deployProgress}
            valueText={`${deployProgress}%`}
            tone={deploying ? 'violet' : deployStage === 5 ? 'green' : 'amber'}
          />
        </div>
      </Panel>

      <div className="deploy-layout" style={{ marginTop: 14 }}>
        <Panel
          title="Deploy new site or container"
          subtitle="One-click project zip (static or full-stack), sample app, or allowlisted image"
          badge={isFullStackZip ? '512M · 1 REPLICA' : '64M SANDBOX'}
        >
          <form ref={formRef} onSubmit={handleDeploy} className="deploy-form">
            <div className="deploy-form-grid">
              <label className="form-field">
                <span>App name</span>
                <input
                  className="input-ctrl"
                  value={appName}
                  onChange={(e) => setAppName(e.target.value)}
                  placeholder="my-site"
                  pattern="^[a-z][a-z0-9-]{2,20}$"
                  required
                />
              </label>
              <label className="form-field">
                <span>{isFullStackZip ? 'Replicas (fixed at 1)' : 'Replicas (1-6)'}</span>
                <input
                  type="number"
                  min={1}
                  max={isFullStackZip ? 1 : 6}
                  disabled={isFullStackZip}
                  className="input-ctrl"
                  value={effectiveReplicas}
                  onChange={(e) => setReplicas(Math.max(1, Math.min(6, Number(e.target.value) || 1)))}
                />
              </label>
            </div>

            <div className="pill-tabs" role="tablist" aria-label="Deployment source">
              <button type="button" className={sourceKind === 'sample' ? 'active' : ''} onClick={() => setSourceKind('sample')}>
                Sample site
              </button>
              <button type="button" className={sourceKind === 'zip' ? 'active' : ''} onClick={() => setSourceKind('zip')}>
                Upload Project (Zip)
              </button>
              <button type="button" className={sourceKind === 'image' ? 'active' : ''} onClick={() => setSourceKind('image')}>
                Container image
              </button>
            </div>

            {sourceKind === 'sample' && (
              samples.length === 0 ? (
                <div className="empty-note">
                  {loading ? 'Loading bundled sample sites from controller...' : 'No sample site templates reported by controller.'}
                </div>
              ) : (
                <div className="sample-cards-grid">
                  {samples.map((s) => (
                    <button
                      key={s.name}
                      type="button"
                      className={`sample-choice ${selectedSample === s.name ? 'active' : ''}`}
                      onClick={() => {
                        setSelectedSample(s.name);
                        if (!appName || samples.some((x) => x.name === appName || `${x.name}-demo` === appName)) {
                          setAppName(s.name);
                        }
                      }}
                    >
                      <strong>{s.title}</strong>
                      <small>{s.desc}</small>
                    </button>
                  ))}
                </div>
              )
            )}

            {sourceKind === 'zip' && (
              <>
                <label className="form-field">
                  <span>Project Type</span>
                  <select
                    className="input-ctrl"
                    aria-label="Project Type"
                    value={projectType}
                    onChange={(e) => {
                      const next: ProjectType = e.target.value === 'auto_detect' ? 'auto_detect' : 'static';
                      setProjectType(next);
                      if (next === 'auto_detect') {
                        setReplicas(1);
                        setAutoscale(false);
                      }
                    }}
                  >
                    <option value="static">Static Website</option>
                    <option value="auto_detect">Full-Stack (Auto-Detect)</option>
                  </select>
                </label>

                <div className="zero-loss-banner warn" role="alert">
                  <strong>⚠ Full-Stack Resource Limit</strong>
                  <span>Full-stack apps are limited to 1 replica and 512MB RAM.</span>
                </div>

                <label className="form-field">
                  <span>
                    {projectType === 'auto_detect'
                      ? 'Upload Project (Zip) (max 10 MB — Python requirements.txt, Node package.json, or static fallback)'
                      : 'Upload Project (Zip) (max 10 MB — HTML/CSS/JS/assets only)'}
                  </span>
                  <input
                    type="file"
                    accept=".zip,application/zip"
                    className="input-ctrl"
                    onChange={(e) => setZipFile(e.target.files?.[0] ?? null)}
                  />
                </label>
              </>
            )}

            {sourceKind === 'image' && (
              <label className="form-field">
                <span>Allowlisted image</span>
                <select className="input-ctrl" value={customImage} onChange={(e) => setCustomImage(e.target.value)}>
                  <option value="nginx:alpine">nginx:alpine</option>
                  <option value="httpd:alpine">httpd:alpine</option>
                </select>
              </label>
            )}

            <div className="deploy-submit-row">
              <label className="switch-label">
                <input
                  type="checkbox"
                  checked={effectiveAutoscale}
                  disabled={!canOp || isFullStackZip}
                  onChange={(e) => setAutoscale(e.target.checked)}
                />
                <span>
                  {isFullStackZip
                    ? 'Autoscale disabled (1 replica limit)'
                    : 'Enable per-app CPU autoscaling'}
                </span>
              </label>
              <button type="submit" className="primary-btn" disabled={!canOp || deploying}>
                {deploying ? 'Deploying...' : canOp ? 'Deploy application' : 'Operator role required'}
              </button>
            </div>
          </form>
        </Panel>

        <Panel title="Gateway & LAN routing" subtitle="Public endpoints for phones and laptops" badge={lanInfo.source.toUpperCase()}>
          <div className="op-note">
            <div><strong>Path routing:</strong> <span className="mono">{lanInfo.gateway_url}/apps/&lt;name&gt;/</span></div>
            <div style={{ marginTop: 4 }}><strong>Host routing:</strong> <span className="mono">http://&lt;name&gt;.localhost:8080</span></div>
            <div className="muted" style={{ marginTop: 6 }}>
              Hosted containers run non-privileged on <span className="mono">sentinel_edge</span> with 64 MB RAM / 0.25 vCPU (static) or 512 MB RAM / 0.5 vCPU (full-stack, 1 replica) and auto-heal if killed.
            </div>
          </div>
        </Panel>
      </div>

      <div className="module-section-title">
        <h3>Hosted applications</h3>
        <span>{apps.length} ACTIVE WORKLOADS</span>
      </div>

      {apps.length === 0 ? (
        <EmptyState
          icon="⇧"
          title="No hosted apps deployed yet"
          description="Pick a sample site above (such as hello, vote, or arena) or upload a static .zip archive to deploy across availability zones."
        />
      ) : (
        <div className="apps-grid">
          {apps.map((app) => (
            <HostedAppCard
              key={app.name}
              app={app}
              lanGatewayUrl={lanInfo.gateway_url}
              canOperate={canOp}
              busyAction={busyAction}
              onKillReplica={(n) => void handleKillReplica(n)}
              onScale={(n, r) => void handleScale(n, r)}
              onDelete={(n) => void handleDelete(n)}
              onToggleAutoscale={(n, v) => void handleToggleAutoscale(n, v)}
              onCopyUrl={(u) => void copyUrl(u)}
            />
          ))}
        </div>
      )}

      <div className="module-section-title">
        <h3>Release history</h3>
        <span>VERSION AUDIT &amp; ROLLBACK</span>
      </div>

      <Panel title="Recent releases" subtitle="Roll back any active app to an earlier release snapshot" badge={`${releases.length} RELEASES`}>
        <Table<AppReleaseRecord>
          rows={releases.slice(0, 20)}
          rowKey={(r) => r.id}
          emptyMessage="No releases recorded yet. Deploy an app above to create release v1."
          columns={[
            { key: 'app', header: 'App', render: (r) => <strong>{r.app_name}</strong> },
            { key: 'ver', header: 'Version', render: (r) => <span className="mono">v{r.version}</span> },
            { key: 'act', header: 'Action', render: (r) => <span className="tag">{r.action}</span> },
            { key: 'src', header: 'Source', render: (r) => <span className="mono">{r.sample || r.source}</span> },
            { key: 'rep', header: 'Replicas', render: (r) => <span className="mono">{r.replicas}</span> },
            { key: 'st', header: 'Status', render: (r) => <Badge tone={r.status === 'success' ? 'ok' : 'bad'}>{r.status}</Badge> },
            { key: 'note', header: 'Details', render: (r) => <span className="small muted">{r.note || new Date(r.timestamp).toLocaleTimeString()}</span> },
            {
              key: 'rb',
              header: 'Rollback',
              render: (r) => {
                const liveApp = activeAppsMap.get(r.app_name);
                const canRollbackThis = Boolean(canOp && liveApp && r.version < liveApp.version && (r.snapshot_path || r.sample || r.source === 'image'));
                return (
                  <button
                    type="button"
                    className="secondary-btn"
                    disabled={!canRollbackThis || busyAction !== null}
                    onClick={() => void handleRollback(r)}
                  >
                    {busyAction === `rollback:${r.id}` ? 'Rolling back...' : 'Rollback'}
                  </button>
                );
              },
            },
          ]}
        />
      </Panel>
    </div>
  );
};
