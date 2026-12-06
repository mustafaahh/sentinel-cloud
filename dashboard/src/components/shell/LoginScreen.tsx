import React, { useState } from 'react';
import type { AuthSession, ThemeMode } from '../../types/sentinel.js';
import { ApiError, loginWithPassword } from '../../lib/api.js';

export interface LoginScreenProps {
  theme: ThemeMode;
  onToggleTheme: () => void;
  onAuthenticated: (session: AuthSession) => void;
  initialMessage?: string | null;
}

export const LoginScreen: React.FC<LoginScreenProps> = ({
  theme,
  onToggleTheme,
  onAuthenticated,
  initialMessage = null,
}) => {
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(initialMessage);
  const [controllerDown, setControllerDown] = useState(false);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const u = username.trim();
    if (!u || !password) {
      setError('Enter both username and password.');
      return;
    }
    setLoading(true);
    setError(null);
    setControllerDown(false);
    try {
      const session = await loginWithPassword(u, password);
      onAuthenticated(session);
    } catch (err) {
      if (err instanceof ApiError && err.isUnreachable) {
        setControllerDown(true);
        setError('Controller is unreachable. You can retry or enter Simulation mode.');
      } else {
        setError(err instanceof Error ? err.message : 'Authentication failed');
      }
    } finally {
      setLoading(false);
    }
  };

  const enterOfflineSimulation = () => {
    onAuthenticated({
      token: '',
      username: username.trim() || 'demo-viewer',
      role: 'viewer',
      simulationDemo: true,
    });
  };

  return (
    <div className="login-shell">
      <div style={{ position: 'fixed', top: 20, right: 20 }}>
        <button
          type="button"
          className="icon-btn"
          aria-label="Toggle color theme"
          onClick={onToggleTheme}
        >
          {theme === 'dark' ? '◐' : '◑'}
        </button>
      </div>

      <section className="login-card" aria-label="Sign in to Sentinel Cloud">
        <div className="brand" style={{ paddingBottom: 18 }}>
          <div className="brand-mark" aria-hidden="true" />
          <div>
            <div className="brand-name">SENTINEL</div>
            <div className="brand-sub">CONTROL PLANE AUTHENTICATION</div>
          </div>
        </div>

        <div>
          <div className="eyebrow" style={{ marginBottom: 4 }}>
            RBAC · JWT ACCESS
          </div>
          <h1 style={{ margin: 0, fontSize: 22, letterSpacing: '-0.04em' }}>
            Sign in to console
          </h1>
          <p className="muted" style={{ margin: '6px 0 0', fontSize: 11 }}>
            Authenticate against the controller to stream live cluster telemetry and WebSocket events.
          </p>
        </div>

        {error && (
          <div className="login-error" role="alert">
            {error}
          </div>
        )}

        <form className="login-form" onSubmit={(e) => void handleSubmit(e)}>
          <div className="login-field">
            <label htmlFor="login-username">Username</label>
            <input
              id="login-username"
              className="field"
              value={username}
              onChange={(e) => setUsername(e.target.value)}
              placeholder="viewer, operator, or admin"
              autoComplete="username"
            />
          </div>

          <div className="login-field">
            <label htmlFor="login-password">Password</label>
            <input
              id="login-password"
              type="password"
              className="field"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              placeholder="Enter password"
              autoComplete="current-password"
            />
          </div>

          <button type="submit" className="primary-btn" disabled={loading} style={{ marginTop: 4 }}>
            {loading ? 'Signing in...' : 'Sign in →'}
          </button>

          {controllerDown && (
            <button
              type="button"
              className="secondary-btn"
              onClick={enterOfflineSimulation}
            >
              Continue in Simulation Mode
            </button>
          )}
        </form>

        <div className="login-hint">
          Role permissions: <b>viewer</b> (read-only), <b>operator</b> (chaos &amp; recovery actions),{' '}
          <b>admin</b> (full config &amp; audit).
          <div style={{ marginTop: 8 }}>
            <a href="/status" style={{ color: 'var(--lav)', textDecoration: 'none' }}>
              View Public Status Page (/status) →
            </a>
          </div>
        </div>
      </section>
    </div>
  );
};
