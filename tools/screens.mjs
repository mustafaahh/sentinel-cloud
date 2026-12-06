import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const ROOT_DIR = path.resolve(__dirname, '..');
const SCREENS_DIR = path.join(ROOT_DIR, 'design', 'screens');
const PROTOTYPE_PATH = path.join(ROOT_DIR, 'design', 'reference', 'sentinel-prototype.html');

const DASHBOARD_URL = process.env.DASHBOARD_URL || 'http://localhost:3000';
const USERNAME = process.env.DASHBOARD_USER || 'admin';
const PASSWORD = process.env.DASHBOARD_PASS || 'admin123';
const ALLOW_SIMULATION = process.env.ALLOW_SIMULATION === '1';

const ROUTES = [
  { id: 'control', title: 'Control Center' },
  { id: 'storage', title: 'Intelligent Storage Command Center' },
  { id: 'filesystem', title: 'Distributed File System' },
  { id: 'jobs', title: 'Batch Job Orchestration' },
  { id: 'scheduler', title: 'Scheduler Lab' },
  { id: 'tenants', title: 'Tenant and SLA Command Center' },
  { id: 'security', title: 'Advanced Cyber Defense Center' },
  { id: 'insights', title: 'Predictive Intelligence' },
  { id: 'deploy', title: 'Release Control' },
  { id: 'vote', title: 'Live Vote and Consensus Lab' },
  { id: 'arena', title: 'Attack Arena' },
  { id: 'scaling', title: 'Predictive Scaling Center' },
];

const VIEWPORTS = [
  { label: '1440', width: 1440, height: 900 },
  { label: '1024', width: 1024, height: 768 },
  { label: '390', width: 390, height: 844 },
];

async function loadPlaywright() {
  const pwEntry = path.join(ROOT_DIR, 'dashboard', 'node_modules', 'playwright-core', 'index.mjs');
  if (!fs.existsSync(pwEntry)) {
    throw new Error(`playwright-core not found at ${pwEntry}. Run npm install in dashboard/ first.`);
  }
  const mod = await import(pathToFileURL(pwEntry).href);
  return mod.chromium;
}

function findBrowserExecutable() {
  const candidates = [
    process.env.PLAYWRIGHT_EXECUTABLE_PATH,
    'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe',
    'C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe',
    'C:\\Program Files\\Microsoft\\Edge\\Application\\msedge.exe',
    '/usr/bin/google-chrome',
    '/usr/bin/chromium',
    '/usr/bin/chromium-browser',
  ].filter(Boolean);
  for (const p of candidates) {
    if (fs.existsSync(p)) return p;
  }
  return undefined;
}

async function checkOverflowAndShell(page, routeId, vp) {
  return page.evaluate(({ expectedRoute, width }) => {
    const errors = [];
    const doc = document.documentElement;
    if (doc.scrollWidth > window.innerWidth + 1) {
      errors.push(`Page horizontal overflow: scrollWidth=${doc.scrollWidth} > innerWidth=${window.innerWidth}`);
    }

    const selectors = ['.topbar', '.module-hero', '.empty-state', '.panel'];
    for (const sel of selectors) {
      for (const el of document.querySelectorAll(sel)) {
        const rect = el.getBoundingClientRect();
        if (rect.width === 0 || rect.height === 0) continue;
        if (el.scrollWidth > el.clientWidth + 2) {
          errors.push(`Element overflow on ${sel}: scrollWidth=${el.scrollWidth} > clientWidth=${el.clientWidth}`);
        }
        if (rect.right > window.innerWidth + 2) {
          errors.push(`Element clipped right on ${sel}: right=${Math.round(rect.right)} > ${window.innerWidth}`);
        }
      }
    }

    const hero = document.querySelector('.module-hero');
    if (!hero) errors.push(`Missing .module-hero on route ${expectedRoute}`);
    const orb = document.querySelector('#aiOrb');
    if (!orb) errors.push(`Missing #aiOrb on route ${expectedRoute}`);
    else {
      const r = orb.getBoundingClientRect();
      if (r.width === 0 || r.height === 0 || r.right > window.innerWidth + 1 || r.bottom > window.innerHeight + 1) {
        errors.push(`Orb out of bounds: ${JSON.stringify(r)}`);
      }
    }

    const sidebar = document.querySelector('#sidebar');
    const menuBtn = document.querySelector('#menuBtn');
    if (width > 820) {
      if (!sidebar || sidebar.getBoundingClientRect().left < -2) {
        errors.push(`Sidebar hidden unexpectedly at width=${width}`);
      }
    } else {
      if (!menuBtn || menuBtn.getBoundingClientRect().width === 0) {
        errors.push(`Mobile menu button missing at width=${width}`);
      }
    }
    return errors;
  }, { expectedRoute: routeId, width: vp.width });
}

async function main() {
  fs.mkdirSync(SCREENS_DIR, { recursive: true });
  const chromium = await loadPlaywright();
  const executablePath = findBrowserExecutable();
  const browser = await chromium.launch({
    headless: true,
    ...(executablePath ? { executablePath } : {}),
  });

  const consoleErrors = [];
  const overflowFailures = [];

  try {
    // 1. Prototype reference screenshots for visual comparison
    if (fs.existsSync(PROTOTYPE_PATH)) {
      const protoCtx = await browser.newContext({ viewport: { width: 1440, height: 900 } });
      const protoPage = await protoCtx.newPage();
      await protoPage.goto(pathToFileURL(PROTOTYPE_PATH).href, { waitUntil: 'domcontentloaded' });
      await protoPage.waitForTimeout(400);
      for (const vp of VIEWPORTS) {
        await protoPage.setViewportSize({ width: vp.width, height: vp.height });
        await protoPage.waitForTimeout(200);
        await protoPage.screenshot({ path: path.join(SCREENS_DIR, `prototype-control-${vp.label}.png`) });
      }
      await protoPage.setViewportSize({ width: 1440, height: 900 });
      for (const pageId of ['storage', 'filesystem', 'jobs', 'scheduler', 'tenants', 'security', 'insights']) {
        await protoPage.click(`.nav-btn[data-page="${pageId}"]`);
        await protoPage.waitForTimeout(250);
        await protoPage.screenshot({ path: path.join(SCREENS_DIR, `prototype-${pageId}-1440.png`) });
      }
      await protoCtx.close();
    }

    // 2. Dashboard shell screenshots & checks
    const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    const page = await context.newPage();
    page.on('pageerror', (err) => consoleErrors.push(`pageerror: ${err.message}`));
    page.on('console', (msg) => {
      if (msg.type() === 'error') {
        consoleErrors.push(`console.error: ${msg.text()}`);
      }
    });

    await page.goto(DASHBOARD_URL, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#login-username', { timeout: 10000 });
    for (const vp of VIEWPORTS) {
      await page.setViewportSize({ width: vp.width, height: vp.height });
      await page.waitForTimeout(150);
      const loginOverflow = await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth + 1);
      if (loginOverflow) {
        overflowFailures.push(`login-${vp.label}: horizontal overflow detected`);
      }
      await page.screenshot({ path: path.join(SCREENS_DIR, `login-${vp.label}.png`) });
    }

    // Authenticate
    await page.setViewportSize({ width: 1440, height: 900 });
    await page.fill('#login-username', USERNAME);
    await page.fill('#login-password', PASSWORD);
    await page.click('button[type="submit"]');
    await page.waitForSelector('#mainNav', { timeout: 10000 });
    await page.waitForSelector('.module-hero', { timeout: 10000 });
    await page
      .waitForFunction(
        () => {
          const el = document.querySelector('[data-testid="connection-pill"]');
          const txt = el?.textContent?.trim();
          return txt === 'LIVE' || txt === 'SIMULATION';
        },
        null,
        { timeout: 10000 }
      )
      .catch(() => {});
    await page.waitForTimeout(200);

    const pillText = (await page.locator('[data-testid="connection-pill"]').innerText()).trim();
    if (!ALLOW_SIMULATION && pillText !== 'LIVE') {
      overflowFailures.push(`Expected LIVE connection pill, got '${pillText}'`);
    }

    // Capture all 12 routes x 3 viewports
    for (const vp of VIEWPORTS) {
      await page.setViewportSize({ width: vp.width, height: vp.height });
      await page.waitForTimeout(320);
      for (const route of ROUTES) {
        await page.evaluate((id) => {
          window.location.hash = `#/${id}`;
        }, route.id);
        await page.waitForFunction(
          (expectedTitle) => {
            const h1 = document.querySelector('.module-hero h1');
            if (!h1 || h1.textContent?.trim() !== expectedTitle) return false;
            const refreshBtn = document.querySelector('.module-hero .secondary-btn');
            if (refreshBtn && refreshBtn.textContent?.includes('Refreshing')) return false;
            return true;
          },
          route.title,
          { timeout: 10000 }
        );
        await page.waitForTimeout(260);

        const errs = await checkOverflowAndShell(page, route.id, vp);
        for (const e of errs) {
          overflowFailures.push(`${route.id}-${vp.label}: ${e}`);
        }
        await page.screenshot({ path: path.join(SCREENS_DIR, `${route.id}-${vp.label}.png`) });
      }
    }

    // Interactive checks: Control Center modals/drawer, Storage & FS checks, AI drawer, SearchOverlay, Light theme, Viewer RBAC
    await page.setViewportSize({ width: 1440, height: 900 });
    await page.evaluate(() => {
      window.location.hash = '#/control';
    });
    await page.waitForTimeout(300);

    // Control Center: topology canvas & node drawer & global map & incident command
    const canvasSize = await page.evaluate(() => {
      const c = document.getElementById('infraCanvas');
      return c ? { w: c.clientWidth, h: c.clientHeight } : null;
    });
    if (!canvasSize || canvasSize.w < 200 || canvasSize.h < 200) {
      overflowFailures.push(`Topology canvas unexpectedly small: ${JSON.stringify(canvasSize)}`);
    }

    await page.click('#goGlobal');
    await page.waitForSelector('.world-map', { timeout: 5000 });
    await page.screenshot({ path: path.join(SCREENS_DIR, 'control-1440-globalmap.png') });
    await page.keyboard.press('Escape');
    await page.waitForTimeout(150);

    await page.click('table[aria-label="8 busiest managed nodes"] tbody tr:first-child');
    await page.waitForSelector('.drawer.open', { timeout: 5000 });
    await page.waitForTimeout(380);
    await page.screenshot({ path: path.join(SCREENS_DIR, 'control-1440-nodedrawer.png') });
    await page.keyboard.press('Escape');
    await page.waitForTimeout(150);

    await page.click('#alertsBtn');
    await page.waitForSelector('.modal-backdrop.open', { timeout: 5000 });
    await page.keyboard.press('Escape');
    await page.waitForTimeout(150);

    await page.click('button:has-text("Incident command")');
    await page.waitForSelector('.chaos-btn-grid', { timeout: 5000 });
    await page.screenshot({ path: path.join(SCREENS_DIR, 'control-1440-incident.png') });
    await page.keyboard.press('Escape');
    await page.waitForTimeout(150);

    // Storage Lab checks
    await page.evaluate(() => {
      window.location.hash = '#/storage';
    });
    await page.waitForSelector('.replica-card', { timeout: 5000 });
    await page.waitForTimeout(350);
    const replicaCount = await page.locator('.replica-card').count();
    if (replicaCount !== 3) {
      overflowFailures.push(`Expected 3 replica cards on Storage Lab, found ${replicaCount}`);
    }
    const storageHasRule = await page.locator('text=R + W > 3').count();
    if (storageHasRule === 0) {
      overflowFailures.push('Storage Lab missing live R + W > 3 rule label');
    }
    await page.fill('input[aria-label="Test write key"]', 'p36_ui_probe');
    await page.fill('input[aria-label="Test write value"]', 'ok-36');
    await page.click('button:has-text("Execute test write")');
    await page.waitForSelector('text=QUORUM MET', { timeout: 8000 });
    await page.click('button:has-text("Execute test read")');
    await page.waitForSelector('text=stale: false', { timeout: 8000 });
    await page.screenshot({ path: path.join(SCREENS_DIR, 'storage-1440-full.png'), fullPage: true });

    // File System checks
    await page.evaluate(() => {
      window.location.hash = '#/filesystem';
    });
    await page.waitForSelector('.chunk-server-card', { timeout: 5000 });
    await page.waitForTimeout(350);
    const chunkSrvCount = await page.locator('.chunk-server-card').count();
    if (chunkSrvCount < 6) {
      overflowFailures.push(`Expected 6 chunk server cards on File System, found ${chunkSrvCount}`);
    }
    await page.screenshot({ path: path.join(SCREENS_DIR, 'filesystem-1440-full.png'), fullPage: true });

    // Batch Jobs checks (P37)
    await page.evaluate(() => {
      window.location.hash = '#/jobs';
    });
    await page.waitForSelector('.job-board', { timeout: 5000 });
    await page.waitForTimeout(350);
    const laneCount = await page.locator('.job-lane').count();
    if (laneCount !== 4) {
      overflowFailures.push(`Expected 4 job lanes on Batch Jobs, found ${laneCount}`);
    }
    await page.click('button:has-text("Submit job")');
    await page.waitForSelector('.modal-backdrop.open', { timeout: 5000 });
    await page.keyboard.press('Escape');
    await page.waitForTimeout(150);
    await page.screenshot({ path: path.join(SCREENS_DIR, 'jobs-1440-full.png'), fullPage: true });

    // Scheduler Lab checks (P37)
    await page.evaluate(() => {
      window.location.hash = '#/scheduler';
    });
    await page.waitForSelector('.calendar-grid', { timeout: 5000 });
    await page.waitForTimeout(350);
    await page.click('button:has-text("Preview") >> nth=0');
    await page.waitForTimeout(300);
    await page.screenshot({ path: path.join(SCREENS_DIR, 'scheduler-1440-full.png'), fullPage: true });

    // Tenants & SLA checks (P37)
    await page.evaluate(() => {
      window.location.hash = '#/tenants';
    });
    await page.waitForSelector('.tenant-card', { timeout: 5000 });
    await page.waitForTimeout(350);
    const tenantCount = await page.locator('.tenant-card').count();
    if (tenantCount < 3) {
      overflowFailures.push(`Expected >= 3 tenant cards on Tenants & SLA, found ${tenantCount}`);
    }
    await page.screenshot({ path: path.join(SCREENS_DIR, 'tenants-1440-full.png'), fullPage: true });

    // Security Center checks (P38)
    await page.evaluate(() => {
      window.location.hash = '#/security';
    });
    await page.waitForSelector('.soc-banner', { timeout: 5000 });
    await page.waitForTimeout(350);
    await page.screenshot({ path: path.join(SCREENS_DIR, 'security-1440-full.png'), fullPage: true });

    // Insights checks (P38)
    await page.evaluate(() => {
      window.location.hash = '#/insights';
    });
    await page.waitForSelector('input[aria-label="Replay timeline scrubber"]', { timeout: 5000 });
    await page.waitForTimeout(550);
    if (!ALLOW_SIMULATION) {
      const simTextCount = await page.locator('text=Simulation Mode').count();
      if (simTextCount > 0) {
        overflowFailures.push('Insights page unexpectedly displayed Simulation Mode while LIVE');
      }
      const csvLoaded = await page.locator('text=CSV LOADED').count();
      if (csvLoaded === 0) {
        overflowFailures.push('Insights page missing CSV LOADED badge from /api/experiments/results');
      }
    }
    await page.screenshot({ path: path.join(SCREENS_DIR, 'insights-1440-full.png'), fullPage: true });

    // Showpiece checks (P39): Deploy, Vote, Arena, Scaling
    for (const [routeId, selector] of [
      ['deploy', '.deploy-form'],
      ['vote', '.vote-ring'],
      ['arena', '.scenario-grid'],
      ['scaling', '.compare-metrics-row'],
    ]) {
      await page.evaluate((id) => {
        window.location.hash = `#/${id}`;
      }, routeId);
      await page.waitForSelector(selector, { timeout: 6000 });
      await page.waitForTimeout(450);
      const placeholderCount = await page.locator('text=will be interactive when this module workspace is enabled').count();
      if (placeholderCount > 0) {
        overflowFailures.push(`${routeId} unexpectedly displayed placeholder message`);
      }
      if (!ALLOW_SIMULATION) {
        const alertCount = await page.locator('[role="alert"]:has-text("Unable to load live")').count();
        if (alertCount > 0) {
          overflowFailures.push(`${routeId} showed live load error banner`);
        }
      }
      await page.screenshot({ path: path.join(SCREENS_DIR, `${routeId}-1440-full.png`), fullPage: true });
    }

    // Public /status page checks without login (P38)
    const statusCtx = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    const statusPage = await statusCtx.newPage();
    statusPage.on('pageerror', (err) => consoleErrors.push(`status pageerror: ${err.message}`));
    statusPage.on('console', (msg) => {
      if (msg.type() === 'error') {
        consoleErrors.push(`status console.error: ${msg.text()}`);
      }
    });
    await statusPage.goto(`${DASHBOARD_URL}/status`, { waitUntil: 'domcontentloaded' });
    await statusPage.waitForSelector('.public-status-shell', { timeout: 10000 });
    await statusPage.waitForFunction(
      (allowSim) => {
        const el = document.querySelector('.public-status-shell');
        const src = el?.getAttribute('data-status-source');
        if (!src || src === 'loading') return false;
        return allowSim ? true : src === 'live';
      },
      ALLOW_SIMULATION,
      { timeout: 10000 }
    );
    await statusPage.waitForTimeout(200);
    const statusLoginCount = await statusPage.locator('#login-username').count();
    if (statusLoginCount > 0) {
      overflowFailures.push('/status unexpectedly showed login form');
    }
    for (const vp of VIEWPORTS) {
      await statusPage.setViewportSize({ width: vp.width, height: vp.height });
      await statusPage.waitForTimeout(200);
      const ovf = await statusPage.evaluate(() => document.documentElement.scrollWidth > window.innerWidth + 1);
      if (ovf) {
        overflowFailures.push(`status-${vp.label}: horizontal overflow detected`);
      }
      await statusPage.screenshot({ path: path.join(SCREENS_DIR, `status-${vp.label}.png`), fullPage: vp.label === '1440' });
    }
    await statusCtx.close();

    await page.evaluate(() => {
      window.location.hash = '#/control';
    });
    await page.waitForTimeout(200);

    await page.click('#aiOrb');
    await page.waitForSelector('.drawer.open', { timeout: 5000 });
    const topicButtons = [
      'Status summary',
      'Recent changes',
      'Next actions',
      'Recovery plan',
    ];
    for (let i = 0; i < topicButtons.length; i++) {
      await page.click(`.quick-prompts button:has-text("${topicButtons[i]}")`);
      await page.waitForFunction(
        (expectedCount) => {
          const lists = document.querySelectorAll('.chat-msg.ai .provenance-list');
          if (lists.length < expectedCount) return false;
          const last = lists[lists.length - 1];
          return last.querySelectorAll('.prov-chip').length > 0;
        },
        i + 1,
        { timeout: 8000 }
      );
    }
    await page.waitForSelector('[data-testid="recovery-approval-card"]', { timeout: 5000 });
    const approveVisible = await page.locator('[data-testid="recovery-approval-card"] button:has-text("Approve recovery")').isVisible();
    if (!approveVisible) {
      overflowFailures.push('Recovery approval button missing for admin user');
    }
    await page.screenshot({ path: path.join(SCREENS_DIR, 'control-1440-ai.png') });
    await page.keyboard.press('Escape');
    await page.waitForTimeout(250);

    await page.keyboard.press('Control+k');
    await page.waitForSelector('#searchOverlay.open', { timeout: 5000 });
    const hasQuickKill = await page.locator('[data-quick-action="kill_api"]').isVisible();
    if (!hasQuickKill) {
      overflowFailures.push('SearchOverlay missing Kill API server quick action for admin user');
    }
    await page.screenshot({ path: path.join(SCREENS_DIR, 'control-1440-search.png') });
    await page.keyboard.press('Escape');
    await page.waitForTimeout(150);

    await page.click('#themeBtn');
    await page.waitForTimeout(200);
    const themeAttr = await page.evaluate(() => document.documentElement.dataset.theme);
    const storedTheme = await page.evaluate(() => localStorage.getItem('sentinel_theme'));
    if (themeAttr !== 'light' || storedTheme !== 'light') {
      overflowFailures.push(`Theme toggle failed, themeAttr=${themeAttr}, stored=${storedTheme}`);
    }
    await page.screenshot({ path: path.join(SCREENS_DIR, 'control-1440-light.png') });
    await page.click('#themeBtn');
    await page.waitForTimeout(150);

    // Verify viewer RBAC hides quick actions and recovery approval button
    await page.click('button:has-text("Sign out")');
    await page.waitForSelector('#login-username', { timeout: 5000 });
    await page.fill('#login-username', 'viewer');
    await page.fill('#login-password', 'viewer123');
    await page.click('button[type="submit"]');
    await page.waitForSelector('#mainNav', { timeout: 10000 });
    await page.waitForTimeout(500);
    await page.keyboard.press('Control+k');
    await page.waitForSelector('#searchOverlay.open', { timeout: 5000 });
    const viewerSeesQuickKill = await page.locator('[data-quick-action="kill_api"]').isVisible();
    if (viewerSeesQuickKill) {
      overflowFailures.push('SearchOverlay quick actions should be hidden for viewer');
    }
    await page.keyboard.press('Escape');
    await page.click('#aiOrb');
    await page.waitForSelector('.drawer.open', { timeout: 5000 });
    await page.click('.quick-prompts button:has-text("Recovery plan")');
    await page.waitForSelector('[data-testid="recovery-approval-card"]', { timeout: 5000 });
    const viewerApproveBtn = await page.locator('[data-testid="recovery-approval-card"] button:has-text("Approve recovery")').count();
    if (viewerApproveBtn > 0) {
      overflowFailures.push('Recovery approve button should be hidden for viewer');
    }
    await page.keyboard.press('Escape');
    const viewerIncidentBtn = await page.locator('button:has-text("Incident command")').count();
    if (viewerIncidentBtn > 0) {
      overflowFailures.push('Incident command button should be hidden for viewer');
    }

    console.log(
      JSON.stringify(
        {
          dashboard_url: DASHBOARD_URL,
          connection_pill: pillText,
          routes_captured: ROUTES.length,
          viewports: VIEWPORTS.map((v) => v.label),
          screens_dir: SCREENS_DIR,
          console_errors: consoleErrors,
          failures: overflowFailures,
        },
        null,
        2
      )
    );

    if (overflowFailures.length > 0 || consoleErrors.length > 0) {
      process.exitCode = 1;
    }
  } finally {
    await browser.close();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
