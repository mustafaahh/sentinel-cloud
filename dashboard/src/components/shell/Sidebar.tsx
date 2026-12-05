import React from 'react';
import type { AuthSession, ModuleId } from '../../types/sentinel.js';
import { MODULE_GROUPS, MODULES, toHashRoute } from '../../lib/modules.js';
import { roleLabel } from '../../lib/auth.js';

export interface SidebarProps {
  activeRoute: ModuleId;
  mobileOpen: boolean;
  onCloseMobile: () => void;
  onSelectModule: (id: ModuleId) => void;
  session: AuthSession;
  onLogout: () => void;
  wsConnected: boolean;
  simulationMode: boolean;
}

export const Sidebar: React.FC<SidebarProps> = ({
  activeRoute,
  mobileOpen,
  onCloseMobile,
  onSelectModule,
  session,
  onLogout,
  wsConnected,
  simulationMode,
}) => {
  const initial = (session.username || 'S').trim().charAt(0).toUpperCase() || 'S';
  const dotColor = simulationMode ? 'var(--amber)' : wsConnected ? 'var(--green)' : 'var(--lav)';

  return (
    <>
      <div
        className={`sidebar-backdrop ${mobileOpen ? 'open' : ''}`}
        onClick={onCloseMobile}
        aria-hidden="true"
      />
      <aside className={`sidebar ${mobileOpen ? 'open' : ''}`} id="sidebar" aria-label="Primary navigation">
        <div className="brand">
          <div className="brand-mark" aria-hidden="true" />
          <div>
            <div className="brand-name">SENTINEL</div>
            <div className="brand-sub">INTELLIGENT OPERATIONS</div>
          </div>
        </div>

        <nav className="nav" id="mainNav">
          {MODULE_GROUPS.map((group) => {
            const items = MODULES.filter((m) => m.group === group);
            return (
              <React.Fragment key={group}>
                <div className="nav-label">{group}</div>
                {items.map((mod) => {
                  const active = activeRoute === mod.id;
                  return (
                    <button
                      key={mod.id}
                      type="button"
                      className={`nav-btn ${active ? 'active' : ''}`}
                      data-page={mod.id}
                      aria-current={active ? 'page' : undefined}
                      onClick={() => {
                        window.location.hash = toHashRoute(mod.id);
                        onSelectModule(mod.id);
                        onCloseMobile();
                      }}
                    >
                      <span className="nav-icon" aria-hidden="true">
                        {mod.icon}
                      </span>
                      <span>{mod.name}</span>
                      <span className="nav-num">{mod.num}</span>
                    </button>
                  );
                })}
              </React.Fragment>
            );
          })}
        </nav>

        <div className="sidebar-bottom">
          <div className="profile">
            <div className="avatar" aria-hidden="true">
              {initial}
            </div>
            <div style={{ minWidth: 0 }}>
              <strong>{session.username}</strong>
              <small>
                {roleLabel(session.role)}
                {session.simulationDemo ? ' · Offline demo' : ''}
              </small>
            </div>
            <span
              style={{ marginLeft: 'auto', color: dotColor, fontSize: 9 }}
              title={simulationMode ? 'Simulation mode' : wsConnected ? 'WebSocket connected' : 'Connecting'}
              aria-hidden="true"
            >
              ●
            </span>
          </div>
          <div className="sidebar-foot">
            <span>SENTINEL CLOUD / 2.1</span>
            <button
              type="button"
              className="secondary-btn"
              style={{ padding: '4px 8px', fontSize: 9 }}
              onClick={onLogout}
            >
              Sign out
            </button>
          </div>
        </div>
      </aside>
    </>
  );
};
