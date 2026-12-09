import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
test('IncidentCommandModal renders prominent Reset Demo button calling POST /api/reset with confirmation and toast', () => {
    const dashDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..');
    const modalSrc = fs.readFileSync(path.join(dashDir, 'src', 'components', 'shell', 'IncidentCommandModal.tsx'), 'utf-8');
    const apiSrc = fs.readFileSync(path.join(dashDir, 'src', 'lib', 'api.ts'), 'utf-8');
    assert.ok(apiSrc.includes("'/api/reset'"));
    assert.ok(modalSrc.includes('canAdmin'));
    assert.ok(modalSrc.includes('Reset Demo'));
    assert.ok(modalSrc.includes('Are you sure you want to reset the entire demo?'));
    assert.ok(modalSrc.includes('Demo reset. All systems healthy.'));
    assert.ok(modalSrc.includes('resetDemo(session.token)'));
    assert.ok(modalSrc.indexOf('Incident timeline') < modalSrc.indexOf('reset-demo-footer'));
});
