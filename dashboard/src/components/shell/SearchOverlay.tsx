import React, { useEffect, useMemo, useRef, useState } from 'react';
import type { AuthSession, ModuleId } from '../../types/sentinel.js';
import { MODULES, toHashRoute } from '../../lib/modules.js';
import { canOperate } from '../../lib/auth.js';

export interface QuickActionItem {
  id: string;
  label: string;
  subtitle: string;
  action: string;
  payload?: Record<string, unknown>;
}

const QUICK_ACTIONS: QuickActionItem[] = [
  {
    id: 'kill_api',
    label: 'Kill API server',
    subtitle: 'Chaos · Stop one API container',
    action: 'kill_api',
  },
  {
    id: 'recover_all',
    label: 'Recover everything',
    subtitle: 'Chaos · Clear faults and heal partition',
    action: 'recover_all',
  },
  {
    id: 'delay_api',
    label: 'Inject 200ms API delay',
    subtitle: 'Chaos · Add 200ms latency for 15s',
    action: 'delay',
    payload: { delay_ms: 200, duration_s: 15 },
  },
  {
    id: 'spike_load',
    label: 'Trigger traffic spike',
    subtitle: 'Chaos · Run 120 rps spike for 15s',
    action: 'spike',
    payload: { rps: 120, duration_s: 15 },
  },
];

export interface SearchOverlayProps {
  open: boolean;
  onClose: () => void;
  session: AuthSession;
  onNavigate: (id: ModuleId) => void;
  onQuickAction: (item: QuickActionItem) => void;
}

export const SearchOverlay: React.FC<SearchOverlayProps> = ({
  open,
  onClose,
  session,
  onNavigate,
  onQuickAction,
}) => {
  const [query, setQuery] = useState('');
  const inputRef = useRef<HTMLInputElement | null>(null);
  const showActions = canOperate(session);

  useEffect(() => {
    if (open) {
      setQuery('');
      const timer = setTimeout(() => inputRef.current?.focus(), 20);
      return () => clearTimeout(timer);
    }
    return undefined;
  }, [open]);

  const clean = query.trim().toLowerCase();

  const matchingModules = useMemo(
    () =>
      MODULES.filter((m) =>
        `${m.num} ${m.name} ${m.group} ${m.desc}`.toLowerCase().includes(clean)
      ),
    [clean]
  );

  const matchingActions = useMemo(() => {
    if (!showActions) return [];
    return QUICK_ACTIONS.filter((a) =>
      `${a.label} ${a.subtitle}`.toLowerCase().includes(clean)
    );
  }, [clean, showActions]);

  if (!open) return null;

  return (
    <div
      className="search-overlay open"
      id="searchOverlay"
      role="dialog"
      aria-modal="true"
      aria-label="Global search and command palette"
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <div className="search-box">
        <input
          ref={inputRef}
          id="globalSearch"
          value={query}
          onChange={(e) => setQuery(e.target.value)}
          placeholder={
            showActions
              ? 'Search 12 modules or quick actions (Kill API server, Recover everything)...'
              : 'Search 12 modules...'
          }
          autoComplete="off"
        />
        <div className="search-results" id="searchResults">
          {matchingModules.length > 0 && (
            <>
              <div className="search-section-label">Modules ({matchingModules.length})</div>
              {matchingModules.map((mod) => (
                <button
                  key={mod.id}
                  type="button"
                  className="search-result"
                  onClick={() => {
                    window.location.hash = toHashRoute(mod.id);
                    onNavigate(mod.id);
                    onClose();
                  }}
                >
                  <span>
                    {mod.icon} &nbsp; {mod.num} · {mod.name}
                  </span>
                  <span className="muted mono small">{mod.group} ↗</span>
                </button>
              ))}
            </>
          )}

          {showActions && matchingActions.length > 0 && (
            <>
              <div className="search-section-label">Quick actions</div>
              {matchingActions.map((act) => (
                <button
                  key={act.id}
                  type="button"
                  className="search-result"
                  data-quick-action={act.id}
                  onClick={() => {
                    onQuickAction(act);
                    onClose();
                  }}
                >
                  <span>⚡ &nbsp; {act.label}</span>
                  <span className="muted mono small">{act.subtitle}</span>
                </button>
              ))}
            </>
          )}

          {matchingModules.length === 0 && matchingActions.length === 0 && (
            <div className="empty-note">No matching modules or commands.</div>
          )}
        </div>
      </div>
    </div>
  );
};
