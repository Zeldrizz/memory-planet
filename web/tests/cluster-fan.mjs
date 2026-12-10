// Real Chrome/MapLibre, deterministic authorized API fixtures. No server writes.
import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';

const origin = process.env.E2E_ORIGIN ?? 'http://127.0.0.1:15176';
assert.ok(['127.0.0.1', 'localhost'].includes(new URL(origin).hostname));
const directory = process.env.E2E_REPORT_DIR ?? '/tmp/memoryplanet-cluster-fan';
await mkdir(directory, { recursive: true });
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--enable-unsafe-swiftshader', '--disable-quic'],
});
const configResponse = await browser.newContext();
const response = await configResponse.request.get('http://127.0.0.1:8080/api/v1/map/config');
assert.ok(response.ok());
const config = await response.json();
await configResponse.close();
const photo = await readFile(new URL('./fixtures/seoul-synthetic.jpg', import.meta.url));
const center = [69.28, 41.31];
const report = { passed: false, scenarios: [], errors: [] };
let page;
try {
  for (const width of (process.env.E2E_WIDTHS ?? '360,390,430,1440').split(',').map(Number)) {
    const context = await browser.newContext({
      viewport: { width, height: width < 500 ? 844 : 1000 },
      isMobile: width < 500,
      hasTouch: width < 500,
      locale: 'ru-RU',
    });
    await context.addInitScript(
      ({ center }) =>
        localStorage.setItem(
          'memoryplanet:camera:fan-check',
          JSON.stringify({ center, zoom: 18.8, pitch: 0, bearing: 0 }),
        ),
      { center },
    );
    page = await context.newPage();
    page.on('pageerror', (e) => report.errors.push(e.message));
    let count = 10;
    let delayed = false;
    let expansionRequests = 0;
    const records = () =>
      Array.from({ length: count }, (_, i) => ({
        id: 'memory-' + i,
        title: 'Прогулка ' + (i + 1),
        owner_name: 'Путешественник',
        owner_id: 'fan-check',
        state: 'PUBLISHED',
        version: 1,
        body_markdown: '',
        tag_ids: [],
        collection_ids: [],
        location: { lon: center[0], lat: center[1], source: 'MANUAL' },
        media: [
          {
            id: 'asset-' + i,
            kind: 'IMAGE',
            state: 'READY',
            variants: [{ id: 'thumb-' + i, role: 'THUMBNAIL' }],
          },
        ],
      }));
    await page.route('**/api/v1/**', async (route) => {
      const url = new URL(route.request().url()),
        path = url.pathname;
      if (path === '/api/v1/map/config') return route.fulfill({ json: config });
      if (path === '/api/v1/auth/session')
        return route.fulfill({
          json: {
            csrf_token: 'synthetic',
            user: {
              id: 'fan-check',
              display_name: 'Путешественник',
              email: 'fan@example.invalid',
              handle: 'fancheck',
              avatar: 'planet-sage',
              locale: 'ru',
              display_timezone: 'UTC',
              state: 'ACTIVE',
              version: 1,
              map_preferences: { remember_view: true },
            },
          },
        });
      if (path === '/api/v1/map/memories')
        return route.fulfill({
          json: {
            viewport_id: url.searchParams.get('viewport_id'),
            items: [
              {
                type: 'cluster',
                id: '',
                title: '',
                lon: center[0],
                lat: center[1],
                count,
                bounds: { west: center[0], east: center[0], south: center[1], north: center[1] },
                cluster_token: 'fan-fixture-' + count,
                previews: records().map((_, i) => ({
                  owner_id: 'map-check',
                  asset_id: 'asset-' + i,
                  variant_id: 'thumb-' + i,
                })),
              },
            ],
          },
        });
      if (path === '/api/v1/map/clusters/expand') {
        expansionRequests++;
        const body = route.request().postDataJSON();
        assert.match(body.cluster_token, /^fan-fixture-/);
        if (delayed) await new Promise((resolve) => setTimeout(resolve, 600));
        return route.fulfill({ json: { items: records() } }).catch(() => {});
      }
      if (path.startsWith('/api/v1/media/'))
        return route.fulfill({ contentType: 'image/jpeg', body: photo });
      if (path === '/api/v1/memory-filters')
        return route.fulfill({
          json: { authors: [], categories: [], tags: [], collections: [], next_cursor: '' },
        });
      assert.equal(route.request().method(), 'GET', 'Unexpected server mutation: ' + path);
      if (path.startsWith('/api/v1/memories/'))
        return route.fulfill({ json: records().find((m) => m.id === path.split('/').pop()) });
      return route.fulfill({ json: { items: [], next_cursor: '' } });
    });
    const ready = async () => {
      await page.goto(origin, { waitUntil: 'domcontentloaded' });
      await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
        timeout: 60000,
      });
      await expect(page.locator('.memory-map-preview')).toBeVisible({ timeout: 30000 });
      await page.waitForTimeout(400);
    };
    const fan = page.locator('.memory-fan');
    const leaves = page.locator('.memory-fan-leaf');
    const settled = async () => {
      await expect(leaves).toHaveCount(count);
      await expect.poll(() => leaves.first().evaluate((b) => Number(b.style.opacity))).toBe(1);
    };
    const geometry = async () => {
      const result = await page.evaluate(() => {
        const rect = (e) => {
          const b = e.getBoundingClientRect();
          return {
            left: b.left,
            right: b.right,
            top: b.top,
            bottom: b.bottom,
            width: b.width,
            height: b.height,
          };
        };
        return {
          map: rect(document.querySelector('.map-canvas')),
          leaves: [...document.querySelectorAll('.memory-fan-leaf')].map(rect),
          controls: [...document.querySelectorAll('.map-tools,.map-coordinate,.memory-fan-toolbar')]
            .map(rect)
            .filter((b) => b.width && b.height),
        };
      });
      const overlap = (a, b) =>
        a.left < b.right && a.right > b.left && a.top < b.bottom && a.bottom > b.top;
      for (const [i, b] of result.leaves.entries()) {
        assert.ok(
          b.left >= result.map.left &&
            b.right <= result.map.right &&
            b.top >= result.map.top &&
            b.bottom <= result.map.bottom,
          'No clipped touch targets',
        );
        assert.ok(b.width >= 44 && b.height >= 44, 'Finger-sized targets');
        for (const other of result.leaves.slice(i + 1))
          assert.ok(!overlap(b, other), 'No overlapping leaves');
        for (const other of result.controls) assert.ok(!overlap(b, other), 'No control overlap');
      }
      return result;
    };
    await ready();
    await page.evaluate(() => {
      window.fanSamples = [];
      window.observeFan = true;
      const tick = () => {
        if (!window.observeFan) return;
        const b = document.querySelector('.memory-fan-leaf');
        window.fanSamples.push({
          time: performance.now(),
          opacity: b ? Number(b.style.opacity) : null,
        });
        requestAnimationFrame(tick);
      };
      requestAnimationFrame(tick);
    });
    await page.locator('.memory-map-preview').click();
    await settled();
    await expect(page.locator('.memory-map-preview')).toBeHidden();
    const positions = await geometry();
    await expect(leaves.locator('img.is-ready')).toHaveCount(count);
    await page.screenshot({ path: directory + '/fan-' + width + '.png' });
    const samples = await page.evaluate(() => {
      window.observeFan = false;
      return window.fanSamples;
    });
    assert.ok(
      samples.filter((s) => s.opacity > 0 && s.opacity < 1).length >= 2,
      'Visible intermediate animation frames',
    );
    const active = samples.filter((s) => s.opacity > 0 && s.opacity < 1);
    const gaps = active.slice(1).map((s, i) => s.time - active[i].time);
    await page.getByRole('button', { name: 'Открыть список воспоминаний', exact: true }).click();
    const panel = page.getByRole('region', { name: 'Воспоминания в этом месте', exact: true });
    await expect(panel).toBeVisible();
    await expect(panel.locator('.memory-list-open')).toHaveCount(count);
    await page.getByRole('button', { name: 'Закрыть список воспоминаний', exact: true }).click();
    await page.locator('.memory-map-preview').click();
    await settled();
    if (width < 500) await leaves.first().tap();
    else await leaves.first().click();
    await expect(page.getByRole('heading', { name: 'Прогулка 1', exact: true })).toBeVisible();
    await expect(fan).toBeHidden();

    // A real two-finger gesture reaches the terminal zoom and automatically
    // expands identical coordinates, without requiring the zoom button.
    count = 2;
    await ready();
    if (width < 500) {
      const session = await context.newCDPSession(page);
      const box = await page.locator('.maplibregl-canvas').boundingBox();
      const touch = (d) => [
        { x: box.x + box.width / 2 - d, y: box.y + box.height / 2 + 50, id: 1 },
        { x: box.x + box.width / 2 + d, y: box.y + box.height / 2 + 50, id: 2 },
      ];
      await session.send('Input.dispatchTouchEvent', {
        type: 'touchStart',
        touchPoints: touch(35),
      });
      for (let i = 1; i <= 12; i++) {
        await session.send('Input.dispatchTouchEvent', {
          type: 'touchMove',
          touchPoints: touch(35 + i * 5),
        });
        await page.waitForTimeout(25);
      }
      await session.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] });
      await session.detach();
    } else await page.getByRole('button', { name: 'Приблизить карту', exact: true }).click();
    await expect
      .poll(
        () =>
          page.evaluate(
            () => JSON.parse(localStorage.getItem('memoryplanet:camera:fan-check')).zoom,
          ),
        { timeout: 10000 },
      )
      .toBe(19);
    await settled();
    await geometry();
    await page.screenshot({ path: directory + '/automatic-' + width + '.png' });
    const mapBox = await page.locator('.maplibregl-canvas').boundingBox();
    await page.mouse.move(mapBox.x + mapBox.width / 2, mapBox.y + mapBox.height - 120);
    await page.mouse.down();
    await page.mouse.move(mapBox.x + mapBox.width / 2 + 20, mapBox.y + mapBox.height - 120, {
      steps: 8,
    });
    await page.waitForTimeout(100);
    await page.mouse.up();
    await expect(fan).toBeHidden();
    await page.waitForTimeout(700);
    await expect(fan).toBeHidden();

    // Too many records for the available area: keep the full list instead of
    // silently limiting it. No fan API request is made before opening the list.
    count = width < 500 ? 100 : 500;
    await ready();
    const before = expansionRequests;
    await page.locator('.memory-map-preview').click();
    await expect(panel).toBeVisible();
    await expect(panel.locator('.memory-list-open')).toHaveCount(count);
    assert.equal(expansionRequests, before + 1);
    await expect(fan).toBeHidden();

    // Cancelling a delayed expansion never reveals a stale reply later.
    count = 6;
    await ready();
    delayed = true;
    await page.locator('.memory-map-preview').click();
    await page.getByRole('button', { name: 'Свернуть метки', exact: true }).click();
    await page.waitForTimeout(1000);
    await expect(fan).toBeHidden();
    await expect(leaves).toHaveCount(0);
    delayed = false;
    await page.emulateMedia({ reducedMotion: 'reduce' });
    await page.locator('.memory-map-preview').click();
    await settled();
    await geometry();
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1));
    report.scenarios.push({
      width,
      passed: true,
      fanMembers: 10,
      automaticMembers: 2,
      largeList: width < 500 ? 100 : 500,
      reducedMotionMembers: 6,
      intermediateFrames: active.length,
      maxFrameGap: Math.max(...gaps),
      positions,
    });
    await context.close();
  }
  assert.deepEqual(report.errors, []);
  report.passed = true;
} catch (error) {
  report.failure = String(error.stack);
  await page?.screenshot({ path: directory + '/failure.png' }).catch(() => {});
  throw error;
} finally {
  await writeFile(directory + '/browser.json', JSON.stringify(report, null, 2));
  await browser.close();
}
console.log(
  JSON.stringify({
    passed: report.passed,
    scenarios: report.scenarios.map((s) => ({
      width: s.width,
      passed: s.passed,
      intermediateFrames: s.intermediateFrames,
      maxFrameGap: s.maxFrameGap,
    })),
  }),
);
