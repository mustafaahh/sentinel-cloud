import type { AuthSession, Role, ThemeMode } from '../types/sentinel.js';

export const AUTH_STORAGE_KEY = 'sentinel_auth_session';
export const THEME_STORAGE_KEY = 'sentinel_theme';

export const ROLE_LEVELS: Record<Role, number> = {
  viewer: 1,
  operator: 2,
  admin: 3,
};

export interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

function defaultStorage(): StorageLike | null {
  try {
    return typeof window !== 'undefined' && window.localStorage ? window.localStorage : null;
  } catch {
    return null;
  }
}

export function normalizeRole(raw: unknown): Role {
  const r = String(raw || '').trim().toLowerCase();
  if (r === 'admin' || r === 'operator' || r === 'viewer') return r;
  return 'viewer';
}

export function hasRole(session: AuthSession | null | undefined, minRole: Role): boolean {
  if (!session) return false;
  return ROLE_LEVELS[normalizeRole(session.role)] >= ROLE_LEVELS[minRole];
}

export function canOperate(session: AuthSession | null | undefined): boolean {
  return hasRole(session, 'operator');
}

export function canAdmin(session: AuthSession | null | undefined): boolean {
  return hasRole(session, 'admin');
}

export function canApproveRecovery(session: AuthSession | null | undefined): boolean {
  return hasRole(session, 'operator');
}

export function canTriggerChaos(session: AuthSession | null | undefined): boolean {
  return hasRole(session, 'operator');
}

export function canManageApps(session: AuthSession | null | undefined): boolean {
  return hasRole(session, 'operator');
}

export function roleLabel(role: Role): string {
  if (role === 'admin') return 'Administrator';
  if (role === 'operator') return 'Operator';
  return 'Viewer (Read-only)';
}

export function parseJwtPayload(token: string): Record<string, unknown> | null {
  try {
    const parts = token.split('.');
    if (parts.length < 2) return null;
    const b64 = parts[1].replace(/-/g, '+').replace(/_/g, '/');
    const padded = b64.padEnd(Math.ceil(b64.length / 4) * 4, '=');
    const binary = atob(padded);
    const bytes = Uint8Array.from(binary, (c) => c.charCodeAt(0));
    const json = new TextDecoder().decode(bytes);
    const parsed: unknown = JSON.parse(json);
    return parsed && typeof parsed === 'object' ? (parsed as Record<string, unknown>) : null;
  } catch {
    return null;
  }
}

export function isTokenExpired(token: string, nowSec: number = Math.floor(Date.now() / 1000)): boolean {
  const claims = parseJwtPayload(token);
  if (!claims) return true;
  const exp = Number(claims.exp);
  if (!Number.isFinite(exp)) return false;
  return exp <= nowSec;
}

export function loadAuthSession(storage: StorageLike | null = defaultStorage()): AuthSession | null {
  if (!storage) return null;
  try {
    const raw = storage.getItem(AUTH_STORAGE_KEY);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as Partial<AuthSession>;
    if (!parsed || typeof parsed.username !== 'string') return null;
    if (parsed.simulationDemo) {
      return {
        token: '',
        username: parsed.username,
        role: normalizeRole(parsed.role),
        simulationDemo: true,
      };
    }
    if (typeof parsed.token !== 'string' || !parsed.token || isTokenExpired(parsed.token)) {
      storage.removeItem(AUTH_STORAGE_KEY);
      return null;
    }
    return {
      token: parsed.token,
      username: parsed.username,
      role: normalizeRole(parsed.role),
      expiresAt: typeof parsed.expiresAt === 'number' ? parsed.expiresAt : undefined,
      simulationDemo: false,
    };
  } catch {
    return null;
  }
}

export function saveAuthSession(
  session: AuthSession,
  storage: StorageLike | null = defaultStorage()
): void {
  if (!storage) return;
  try {
    storage.setItem(AUTH_STORAGE_KEY, JSON.stringify(session));
  } catch {
    // Ignore storage quota errors
  }
}

export function clearAuthSession(storage: StorageLike | null = defaultStorage()): void {
  if (!storage) return;
  try {
    storage.removeItem(AUTH_STORAGE_KEY);
  } catch {
    // Ignore
  }
}

export function loadTheme(storage: StorageLike | null = defaultStorage()): ThemeMode {
  if (!storage) return 'dark';
  try {
    return storage.getItem(THEME_STORAGE_KEY) === 'light' ? 'light' : 'dark';
  } catch {
    return 'dark';
  }
}

export function saveTheme(theme: ThemeMode, storage: StorageLike | null = defaultStorage()): void {
  if (!storage) return;
  try {
    storage.setItem(THEME_STORAGE_KEY, theme);
  } catch {
    // Ignore
  }
}
