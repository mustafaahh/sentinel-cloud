import React, { useCallback, useEffect, useReducer, useRef, useState } from 'react';
import type {
  AiOrbState,
  AuthSession,
  ModuleId,
  ThemeMode,
  ToastItem,
} from './types/sentinel.js';
import {
  ApiError,
  buildWebSocketUrl,
  fetchEvents,
  fetchMetricsHistory,
  fetchMetricsSummary,
  fetchNodes,
  fetchOverview,
  fetchSla,
  triggerChaosAction,
} from './lib/api.js';
import {
  clearAuthSession,
  loadAuthSession,
  loadTheme,
  saveAuthSession,
  saveTheme,
} from './lib/auth.js';
import { MODULE_MAP, parseHashRoute, toHashRoute } from './lib/modules.js';
import {
  INITIAL_SENTINEL_STATE,
  sentinelReducer,
  SentinelWsClient,
} from './store/sentinelStore.js';
import {
  AiCompanionDrawer,
  AiOrb,
  AlertsModal,
  IncidentCommandModal,
  LoginScreen,
  SearchOverlay,
  Sidebar,
  ToastArea,
  Topbar,
} from './components/shell/index.js';
import type { QuickActionItem } from './components/shell/index.js';
import { ModulePage } from './pages/ModulePage.js';
import { PublicStatusPage } from './pages/PublicStatusPage.js';

function isStatusRoute(): boolean {
  const path = window.location.pathname.replace(/\/+$/, '').toLowerCase();
  const hash = window.location.hash.replace(/^#\/?/, '').trim().toLowerCase();
  return path === '/status' || hash === 'status';
}

export const App: React.FC = () => {
  const [theme, setTheme] = useState<ThemeMode>(() => loadTheme());
  const [session, setSession] = useState<AuthSession | null>(() => loadAuthSession());
  const [authNotice, setAuthNotice] = useState<string | null>(null);
  const [publicStatusRoute, setPublicStatusRoute] = useState<boolean>(() => isStatusRoute());
  const [activeRoute, setActiveRoute] = useState<ModuleId>(() => parseHashRoute(window.location.hash));
  const [state, dispatch] = useReducer(sentinelReducer, INITIAL_SENTINEL_STATE);

  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [searchOpen, setSearchOpen] = useState(false);
  const [alertsOpen, setAlertsOpen] = useState(false);
  const [incidentOpen, setIncidentOpen] = useState(false);
  const [aiOpen, setAiOpen] = useState(false);
  const [acknowledgedIds, setAcknowledgedIds] = useState<string[]>([]);
  const [transientOrbState, setTransientOrbState] = useState<AiOrbState | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  const [toasts, setToasts] = useState<ToastItem[]>([]);

  const wsRef = useRef<SentinelWsClient | null>(null);

  const addToast = useCallback(
    (title: string, message: string, tone: ToastItem['tone'] = 'violet') => {
      const id = `t-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
      setToasts((prev) => [...prev.slice(-3), { id, title, message, tone }]);
      setTimeout(() => {
        setToasts((prev) => prev.filter((item) => item.id !== id));
      }, 3600);
    },
    []
  );

  const dismissToast = useCallback((id: string) => {
    setToasts((prev) => prev.filter((item) => item.id !== id));
  }, []);

  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    saveTheme(theme);
  }, [theme]);

  useEffect(() => {
    if (!isStatusRoute() && !window.location.hash) {
      window.location.hash = toHashRoute('control');
    }
    const onNavChange = () => {
      setPublicStatusRoute(isStatusRoute());
      setActiveRoute(parseHashRoute(window.location.hash));
    };
    window.addEventListener('hashchange', onNavChange);
    window.addEventListener('popstate', onNavChange);
    return () => {
      window.removeEventListener('hashchange', onNavChange);
      window.removeEventListener('popstate', onNavChange);
    };
  }, []);

  const handleUnauthorized = useCallback(() => {
    wsRef.current?.dispose();
    wsRef.current = null;
    clearAuthSession();
    setSession(null);
    dispatch({ type: 'RESET_STORE' });
    setAuthNotice('Session expired or unauthorized. Please sign in again.');
  }, []);

  const handleLogout = useCallback(() => {
    wsRef.current?.dispose();
    wsRef.current = null;
    clearAuthSession();
    setSession(null);
    dispatch({ type: 'RESET_STORE' });
    setAuthNotice(null);
  }, []);

  const hydrateLive = useCallback(
    async (showToast = false) => {
      if (!session) return;
      if (session.simulationDemo || !session.token) {
        dispatch({ type: 'ENTER_SIMULATION' });
        if (showToast) {
          addToast('Simulation snapshot', 'Controller offline — displaying sample telemetry.', 'amber');
        }
        return;
      }

      setRefreshing(true);
      try {
        const [overview, nodes, events, metrics, metricsHistory, sla] = await Promise.all([
          fetchOverview(session.token),
          fetchNodes(session.token),
          fetchEvents(session.token, 50),
          fetchMetricsSummary(session.token),
          fetchMetricsHistory(session.token, 120),
          fetchSla(session.token),
        ]);
        dispatch({
          type: 'HYDRATE_LIVE',
          payload: { overview, nodes, events, metrics, metricsHistory, sla },
        });
        if (showToast) {
          addToast('Telemetry refreshed', 'Live controller snapshot updated.', 'green');
        }
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) {
          handleUnauthorized();
          return;
        }
        if (err instanceof ApiError && err.isUnreachable) {
          dispatch({ type: 'ENTER_SIMULATION', error: err.message });
          if (showToast) {
            addToast('Simulation fallback', 'Controller unreachable — switched to SIMULATION mode.', 'amber');
          }
          return;
        }
        const msg = err instanceof Error ? err.message : 'Failed to load controller state';
        dispatch({ type: 'SET_ERROR', error: msg });
        if (showToast) {
          addToast('Refresh failed', msg, 'red');
        }
      } finally {
        setRefreshing(false);
      }
    },
    [session, addToast, handleUnauthorized]
  );

  useEffect(() => {
    if (!session) return undefined;
    void hydrateLive(false);

    if (session.simulationDemo || !session.token) {
      return undefined;
    }

    const client = new SentinelWsClient({
      url: buildWebSocketUrl(session.token),
      onAction: (action) => dispatch(action),
      onUnauthorized: handleUnauthorized,
      onReconnectExhausted: () => {
        dispatch({
          type: 'ENTER_SIMULATION',
          error: 'WebSocket connection unreachable',
        });
      },
      maxRetriesBeforeSimulation: 2,
    });
    wsRef.current = client;
    client.connect();

    const pollTimer = setInterval(async () => {
      try {
        const [overview, metrics, sla] = await Promise.all([
          fetchOverview(session.token),
          fetchMetricsSummary(session.token),
          fetchSla(session.token),
        ]);
        dispatch({ type: 'UPDATE_OVERVIEW', overview });
        dispatch({ type: 'UPDATE_METRICS', metrics });
        dispatch({ type: 'UPDATE_SLA', sla });
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) {
          handleUnauthorized();
        } else if (err instanceof ApiError && err.isUnreachable) {
          dispatch({ type: 'ENTER_SIMULATION', error: err.message });
        }
      }
    }, 5000);

    return () => {
      clearInterval(pollTimer);
      client.dispose();
      wsRef.current = null;
    };
  }, [session, hydrateLive, handleUnauthorized]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        if (!session) return;
        e.preventDefault();
        setSearchOpen((prev) => !prev);
      } else if (e.key === 'Escape') {
        setSearchOpen(false);
        setAiOpen(false);
        setAlertsOpen(false);
        setIncidentOpen(false);
        setMobileMenuOpen(false);
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [session]);

  const toggleTheme = useCallback(() => {
    setTheme((prev) => {
      const next: ThemeMode = prev === 'dark' ? 'light' : 'dark';
      if (session) {
        addToast('Appearance updated', `${next === 'dark' ? 'Graphite dark' : 'Light'} theme enabled.`);
      }
      return next;
    });
  }, [session, addToast]);

  const handleQuickAction = useCallback(
    async (item: QuickActionItem) => {
      if (!session) return;
      if (state.connectionMode === 'simulation' || !session.token) {
        addToast('Controller offline', `${item.label} requires a live controller connection.`, 'amber');
        return;
      }
      setTransientOrbState('executing');
      try {
        await triggerChaosAction(session.token, item.action, item.payload ?? {});
        addToast('Action executed', `${item.label} dispatched to controller.`, 'green');
        await hydrateLive(false);
      } catch (err) {
        if (err instanceof ApiError && err.isUnauthorized) {
          handleUnauthorized();
          return;
        }
        addToast(
          'Action failed',
          err instanceof Error ? err.message : `Failed to run ${item.label}`,
          'red'
        );
      } finally {
        setTimeout(() => setTransientOrbState(null), 900);
      }
    },
    [session, state.connectionMode, addToast, hydrateLive, handleUnauthorized]
  );

  if (publicStatusRoute) {
    return (
      <PublicStatusPage
        theme={theme}
        onToggleTheme={toggleTheme}
        isAuthenticated={Boolean(session)}
        onGoToSignIn={() => {
          if (window.location.pathname.replace(/\/+$/, '').toLowerCase() === '/status') {
            window.history.pushState({}, '', '/#/control');
          } else {
            window.location.hash = toHashRoute('control');
          }
          setPublicStatusRoute(false);
          setActiveRoute('control');
        }}
      />
    );
  }

  if (!session) {
    return (
      <LoginScreen
        theme={theme}
        onToggleTheme={toggleTheme}
        initialMessage={authNotice}
        onAuthenticated={(newSession) => {
          saveAuthSession(newSession);
          setAuthNotice(null);
          setSession(newSession);
        }}
      />
    );
  }

  const currentModule = MODULE_MAP[activeRoute] ?? MODULE_MAP.control;
  const ackSet = new Set(acknowledgedIds);
  const openIncidents = (state.overview?.open_incidents ?? []).filter((e) => !ackSet.has(e.id));
  const criticalIncidents = openIncidents.filter((e) => e.severity.toLowerCase() === 'critical');
  const openIncidentsCount = openIncidents.length;
  const criticalCount = criticalIncidents.length;

  const orbState: AiOrbState =
    transientOrbState ?? (criticalCount > 0 ? 'incident' : 'idle');

  return (
    <div className="app" id="app">
      <Sidebar
        activeRoute={activeRoute}
        mobileOpen={mobileMenuOpen}
        onCloseMobile={() => setMobileMenuOpen(false)}
        onSelectModule={setActiveRoute}
        session={session}
        onLogout={handleLogout}
        wsConnected={state.wsConnected}
        simulationMode={state.connectionMode === 'simulation'}
      />

      <main className="main">
        <Topbar
          moduleName={currentModule.name}
          connectionMode={state.connectionMode}
          alertCount={openIncidentsCount}
          criticalCount={criticalCount}
          theme={theme}
          onOpenMenu={() => setMobileMenuOpen((prev) => !prev)}
          onOpenSearch={() => setSearchOpen(true)}
          onOpenAlerts={() => setAlertsOpen(true)}
          onToggleTheme={toggleTheme}
        />

        {criticalCount > 0 && (
          <div className="incident-mode-bar" role="alert" data-testid="incident-mode-banner">
            <div className="incident-mode-info">
              <span className="status dot bad">INCIDENT MODE</span>
              <strong>
                {criticalCount} critical incident(s): {criticalIncidents[0].message}
              </strong>
            </div>
            <div style={{ display: 'flex', gap: 8, flexShrink: 0 }}>
              <button
                type="button"
                className="secondary-btn"
                style={{ padding: '5px 10px', fontSize: 10 }}
                onClick={() => setIncidentOpen(true)}
              >
                Timeline &amp; command
              </button>
              <button
                type="button"
                className="secondary-btn"
                style={{ padding: '5px 10px', fontSize: 10 }}
                onClick={() => setAiOpen(true)}
              >
                Ask AI
              </button>
            </div>
          </div>
        )}

        <section className="content" id="pageContent">
          <ModulePage
            moduleDef={currentModule}
            session={session}
            state={state}
            acknowledgedIds={acknowledgedIds}
            refreshing={refreshing}
            onRefresh={() => void hydrateLive(true)}
            onOpenAlerts={() => setAlertsOpen(true)}
            onOpenIncidentCommand={() => setIncidentOpen(true)}
            onOpenAi={() => setAiOpen(true)}
            onNotify={addToast}
            onUnauthorized={handleUnauthorized}
            onUpdateSession={(next) => {
              saveAuthSession(next);
              setSession(next);
            }}
          />
        </section>
      </main>

      <AiOrb state={orbState} onClick={() => setAiOpen(true)} />

      <AiCompanionDrawer
        open={aiOpen}
        onClose={() => setAiOpen(false)}
        session={session}
        connectionMode={state.connectionMode}
        onOrbStateChange={(next) => setTransientOrbState(next === 'idle' ? null : next)}
        onNotify={addToast}
        onAfterRecovery={() => hydrateLive(false)}
        onUnauthorized={handleUnauthorized}
      />

      <AlertsModal
        open={alertsOpen}
        onClose={() => setAlertsOpen(false)}
        session={session}
        connectionMode={state.connectionMode}
        overview={state.overview}
        events={state.events}
        acknowledgedIds={acknowledgedIds}
        onLocalAcknowledge={(ids) =>
          setAcknowledgedIds((prev) => Array.from(new Set([...prev, ...ids])))
        }
        onDiagnoseAi={() => {
          setAlertsOpen(false);
          setAiOpen(true);
        }}
        onAfterRecovery={() => hydrateLive(false)}
        onNotify={addToast}
        onUnauthorized={handleUnauthorized}
      />

      <IncidentCommandModal
        open={incidentOpen}
        onClose={() => setIncidentOpen(false)}
        session={session}
        connectionMode={state.connectionMode}
        overview={state.overview}
        criticalIncidents={criticalIncidents}
        onDiagnoseAi={() => {
          setIncidentOpen(false);
          setAiOpen(true);
        }}
        onAfterAction={() => hydrateLive(false)}
        onResetLocal={() => setAcknowledgedIds([])}
        onNotify={addToast}
        onUnauthorized={handleUnauthorized}
      />

      <SearchOverlay
        open={searchOpen}
        onClose={() => setSearchOpen(false)}
        session={session}
        onNavigate={setActiveRoute}
        onQuickAction={(item) => void handleQuickAction(item)}
      />

      <ToastArea toasts={toasts} onDismiss={dismissToast} />
    </div>
  );
};
