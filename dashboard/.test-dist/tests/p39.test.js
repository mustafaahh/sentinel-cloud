import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { generateQrMatrix, versionBits } from '../src/lib/qr.js';
import { buildSimulatedCapacity } from '../src/lib/p39SampleData.js';
import { INITIAL_SENTINEL_STATE, sentinelReducer } from '../src/store/sentinelStore.js';
test('generateQrMatrix produces valid ISO 18004 finder and timing patterns', () => {
    assert.equal(versionBits(7), 0x07c94);
    const shortGrid = generateQrMatrix('http://192.168.1.50:8080/apps/vote/');
    const n = shortGrid.length;
    assert.ok(n >= 25 && (n - 17) % 4 === 0, `unexpected QR size ${n}`);
    // Top-left 7x7 finder outer border and 3x3 center
    for (let i = 0; i < 7; i += 1) {
        assert.equal(shortGrid[0][i], true);
        assert.equal(shortGrid[6][i], true);
        assert.equal(shortGrid[i][0], true);
        assert.equal(shortGrid[i][6], true);
    }
    assert.equal(shortGrid[1][1], false);
    assert.equal(shortGrid[3][3], true);
    // Timing patterns along row 6 and col 6
    for (let i = 8; i < n - 8; i += 1) {
        assert.equal(shortGrid[6][i], i % 2 === 0);
        assert.equal(shortGrid[i][6], i % 2 === 0);
    }
    // Version 7+ long URL test
    const longGrid = generateQrMatrix('http://192.168.100.200:8080/apps/very-long-hosted-app-name/?poll=demo&ref=sentinel-cloud-qr-check-1234567890');
    assert.ok(longGrid.length >= 41);
});
test('sentinelReducer stores WS_ARENA_LEADERBOARD updates and capacity simulator calculates headroom', () => {
    const next = sentinelReducer(INITIAL_SENTINEL_STATE, {
        type: 'WS_ARENA_LEADERBOARD',
        payload: {
            leaderboard: [{ player_id: 'plr_1', handle: 'cyber-fox', score: 15, rank: 1 }],
            total_players: 1,
            site_status: 'holding',
        },
    });
    assert.equal(next.arenaLeaderboard?.total_players, 1);
    assert.equal(next.arenaLeaderboard?.site_status, 'holding');
    const base = buildSimulatedCapacity(0, 0, 15, 80);
    const boosted = buildSimulatedCapacity(32, 128, 30, 80);
    assert.ok(boosted.projected_peak_cpu_pct < base.projected_peak_cpu_pct);
    assert.ok(boosted.headroom_pct > base.headroom_pct);
});
test('DeployPage supports Upload Project (Zip), Project Type selector, and full-stack warning', () => {
    const dashDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..');
    const deploySrc = fs.readFileSync(path.join(dashDir, 'src', 'pages', 'DeployPage.tsx'), 'utf-8');
    const apiSrc = fs.readFileSync(path.join(dashDir, 'src', 'lib', 'p39Api.ts'), 'utf-8');
    assert.ok(deploySrc.includes('Upload Project (Zip)'));
    assert.ok(deploySrc.includes('Project Type'));
    assert.ok(deploySrc.includes('Static Website'));
    assert.ok(deploySrc.includes('Full-Stack (Auto-Detect)'));
    assert.ok(deploySrc.includes('auto_detect'));
    assert.ok(deploySrc.includes('Full-stack apps are limited to 1 replica and 512MB RAM.'));
    assert.ok(apiSrc.includes("fd.append('type', payload.type)"));
});
