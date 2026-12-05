import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AUTH_STORAGE_KEY,
  canAdmin,
  canApproveRecovery,
  canManageApps,
  canOperate,
  canTriggerChaos,
  clearAuthSession,
  hasRole,
  isTokenExpired,
  loadAuthSession,
  loadTheme,
  normalizeRole,
  parseJwtPayload,
  roleLabel,
  saveAuthSession,
  saveTheme,
} from '../src/lib/auth.js';
import type { StorageLike } from '../src/lib/auth.js';
import { MODULES, parseHashRoute, toHashRoute } from '../src/lib/modules.js';
import type { AuthSession } from '../src/types/sentinel.js';

function createMemoryStorage(): StorageLike {
  const map = new Map<string, string>();
  return {
    getItem: (k) => map.get(k) ?? null,
    setItem: (k, v) => {
      map.set(k, v);
    },
    removeItem: (k) => {
      map.delete(k);
    },
  };
}

function makeFakeJwt(payload: Record<string, unknown>): string {
  const header = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url');
  const body = Buffer.from(JSON.stringify(payload)).toString('base64url');
  return `${header}.${body}.sig`;
}

test('role hierarchy hides/disables operator & admin actions for viewers', () => {
  const viewer: AuthSession = { token: 't', username: 'v', role: 'viewer' };
  const operator: AuthSession = { token: 't', username: 'o', role: 'operator' };
  const admin: AuthSession = { token: 't', username: 'a', role: 'admin' };

  assert.equal(hasRole(null, 'viewer'), false);
  assert.equal(hasRole(viewer, 'viewer'), true);
  assert.equal(hasRole(viewer, 'operator'), false);
  assert.equal(canOperate(viewer), false);
  assert.equal(canApproveRecovery(viewer), false);
  assert.equal(canTriggerChaos(viewer), false);
  assert.equal(canManageApps(viewer), false);
  assert.equal(canAdmin(viewer), false);

  assert.equal(canOperate(operator), true);
  assert.equal(canApproveRecovery(operator), true);
  assert.equal(canTriggerChaos(operator), true);
  assert.equal(canManageApps(operator), true);
  assert.equal(canAdmin(operator), false);

  assert.equal(canOperate(admin), true);
  assert.equal(canApproveRecovery(admin), true);
  assert.equal(canAdmin(admin), true);

  assert.equal(normalizeRole('ADMIN'), 'admin');
  assert.equal(normalizeRole('unknown'), 'viewer');
  assert.equal(roleLabel('viewer'), 'Viewer (Read-only)');
});

test('JWT parsing, expiry checks, session persistence, and theme storage', () => {
  const storage = createMemoryStorage();
  const futureExp = Math.floor(Date.now() / 1000) + 3600;
  const pastExp = Math.floor(Date.now() / 1000) - 60;

  const validToken = makeFakeJwt({ sub: 'alice', role: 'operator', exp: futureExp });
  const expiredToken = makeFakeJwt({ sub: 'alice', role: 'operator', exp: pastExp });

  assert.equal(parseJwtPayload(validToken)?.sub, 'alice');
  assert.equal(isTokenExpired(validToken), false);
  assert.equal(isTokenExpired(expiredToken), true);
  assert.equal(isTokenExpired('not-a-jwt'), true);

  saveAuthSession({ token: validToken, username: 'alice', role: 'operator' }, storage);
  const loaded = loadAuthSession(storage);
  assert.equal(loaded?.username, 'alice');
  assert.equal(loaded?.role, 'operator');

  saveAuthSession({ token: expiredToken, username: 'alice', role: 'operator' }, storage);
  assert.equal(loadAuthSession(storage), null);
  assert.equal(storage.getItem(AUTH_STORAGE_KEY), null);

  clearAuthSession(storage);
  assert.equal(loadTheme(storage), 'dark');
  saveTheme('light', storage);
  assert.equal(loadTheme(storage), 'light');
});

test('hash routes cover all 12 modules', () => {
  assert.equal(MODULES.length, 12);
  assert.equal(parseHashRoute(''), 'control');
  assert.equal(parseHashRoute('#/invalid'), 'control');
  for (const mod of MODULES) {
    assert.equal(parseHashRoute(toHashRoute(mod.id)), mod.id);
    assert.equal(parseHashRoute(`#/${mod.num}`), mod.id);
  }
});
