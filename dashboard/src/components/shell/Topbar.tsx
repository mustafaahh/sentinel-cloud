import React from 'react';
import type { ConnectionMode, ThemeMode } from '../../types/sentinel.js';

export interface TopbarProps {
  moduleName: string;
  connectionMode: ConnectionMode;
  alertCount: number;
  criticalCount: number;
  theme: ThemeMode;
  onOpenMenu: () => void;
  onOpenSearch: () => void;
  onOpenAlerts: () => void;
  onToggleTheme: () => void;
}

export const Topbar: React.FC<TopbarProps> = ({
  moduleName,
  connectionMode,
  alertCount,
  criticalCount,
  theme,
  onOpenMenu,
  onOpenSearch,
  onOpenAlerts,
  onToggleTheme,
}) => {
  const pillClass =
    connectionMode === 'simulation'
      ? 'live-pill simulation'
      : connectionMode === 'connecting'
        ? 'live-pill connecting'
        : 'live-pill';

  const pillText =
    connectionMode === 'simulation'
      ? 'SIMULATION'
      : connectionMode === 'connecting'
        ? 'CONNECTING'
        : 'LIVE';

  return (
    <header className="topbar">
      <div style={{ display: 'flex', alignItems: 'center', gap: 12, minWidth: 0 }}>
        <button
          type="button"
          className="icon-btn mobile-menu"
          id="menuBtn"
          aria-label="Open navigation"
          onClick={onOpenMenu}
        >
          ☰
        </button>
        <div className="crumb">
          <span className="crumb-prefix">WORKSPACE</span>
          <span className="crumb-prefix">／</span>
          <b id="crumbName">{moduleName}</b>
        </div>
      </div>

      <div className="top-actions">
        <div className={pillClass} data-testid="connection-pill" role="status">
          <span className="pulse" aria-hidden="true" />
          <span>{pillText}</span>
        </div>

        <button
          type="button"
          className="ghost-btn"
          id="searchBtn"
          aria-label="Search modules and actions"
          onClick={onOpenSearch}
        >
          <span aria-hidden="true">⌕</span>
          <span className="search-label">Search</span>
          <span className="muted search-kbd">⌘K</span>
        </button>

        <button
          type="button"
          className="icon-btn"
          id="alertsBtn"
          title="Active alerts and incidents"
          aria-label={`Alerts (${alertCount})`}
          onClick={onOpenAlerts}
        >
          <span aria-hidden="true">🔔</span>
          <span className={`bell-count ${criticalCount > 0 ? 'alert' : ''}`}>{alertCount}</span>
        </button>

        <button
          type="button"
          className="icon-btn"
          id="themeBtn"
          title="Toggle color theme"
          aria-label="Toggle color theme"
          onClick={onToggleTheme}
        >
          {theme === 'dark' ? '◐' : '◑'}
        </button>
      </div>
    </header>
  );
};
