export const AUTH_STORAGE_KEY = 'sentinel_auth_session';
export const THEME_STORAGE_KEY = 'sentinel_theme';
export const ROLE_LEVELS = {
    viewer: 1,
    operator: 2,
    admin: 3,
};
function defaultStorage() {
    try {
        return typeof window !== 'undefined' && window.localStorage ? window.localStorage : null;
    }
    catch {
        return null;
    }
}
export function normalizeRole(raw) {
    const r = String(raw || '').trim().toLowerCase();
    if (r === 'admin' || r === 'operator' || r === 'viewer')
        return r;
    return 'viewer';
}
export function hasRole(session, minRole) {
    if (!session)
        return false;
    return ROLE_LEVELS[normalizeRole(session.role)] >= ROLE_LEVELS[minRole];
}
export function canOperate(session) {
    return hasRole(session, 'operator');
}
export function canAdmin(session) {
    return hasRole(session, 'admin');
}
export function canApproveRecovery(session) {
    return hasRole(session, 'operator');
}
export function canTriggerChaos(session) {
    return hasRole(session, 'operator');
}
export function canManageApps(session) {
    return hasRole(session, 'operator');
}
export function roleLabel(role) {
    if (role === 'admin')
        return 'Administrator';
    if (role === 'operator')
        return 'Operator';
    return 'Viewer (Read-only)';
}
export function parseJwtPayload(token) {
    try {
        const parts = token.split('.');
        if (parts.length < 2)
            return null;
        const b64 = parts[1].replace(/-/g, '+').replace(/_/g, '/');
        const padded = b64.padEnd(Math.ceil(b64.length / 4) * 4, '=');
        const binary = atob(padded);
        const bytes = Uint8Array.from(binary, (c) => c.charCodeAt(0));
        const json = new TextDecoder().decode(bytes);
        const parsed = JSON.parse(json);
        return parsed && typeof parsed === 'object' ? parsed : null;
    }
    catch {
        return null;
    }
}
export function isTokenExpired(token, nowSec = Math.floor(Date.now() / 1000)) {
    const claims = parseJwtPayload(token);
    if (!claims)
        return true;
    const exp = Number(claims.exp);
    if (!Number.isFinite(exp))
        return false;
    return exp <= nowSec;
}
export function loadAuthSession(storage = defaultStorage()) {
    if (!storage)
        return null;
    try {
        const raw = storage.getItem(AUTH_STORAGE_KEY);
        if (!raw)
            return null;
        const parsed = JSON.parse(raw);
        if (!parsed || typeof parsed.username !== 'string')
            return null;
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
    }
    catch {
        return null;
    }
}
export function saveAuthSession(session, storage = defaultStorage()) {
    if (!storage)
        return;
    try {
        storage.setItem(AUTH_STORAGE_KEY, JSON.stringify(session));
    }
    catch {
        // Ignore storage quota errors
    }
}
export function clearAuthSession(storage = defaultStorage()) {
    if (!storage)
        return;
    try {
        storage.removeItem(AUTH_STORAGE_KEY);
    }
    catch {
        // Ignore
    }
}
export function loadTheme(storage = defaultStorage()) {
    if (!storage)
        return 'dark';
    try {
        return storage.getItem(THEME_STORAGE_KEY) === 'light' ? 'light' : 'dark';
    }
    catch {
        return 'dark';
    }
}
export function saveTheme(theme, storage = defaultStorage()) {
    if (!storage)
        return;
    try {
        storage.setItem(THEME_STORAGE_KEY, theme);
    }
    catch {
        // Ignore
    }
}
