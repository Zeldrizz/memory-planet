// Deterministic UI fixtures; the real map renderer and image loading run in Chrome.
// All application responses are intercepted. No account or server data is changed.
import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';

const origin = process.env.E2E_ORIGIN ?? 'http://127.0.0.1:15174';
assert.ok(['127.0.0.1', 'localhost'].includes(new URL(origin).hostname));
const directory = process.env.E2E_REPORT_DIR ?? '/tmp/memoryplanet-stable-clusters';
await mkdir(directory, { recursive: true });
const browser = await chromium.launch({
  executablePath: process.env.E2E_CHROME ?? '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--enable-unsafe-swiftshader', '--disable-quic'],
});
const report = { passed: false, scenarios: [], errors: [] };
const closeUp = process.env.E2E_CLUSTER_SCENARIO === 'max-zoom';
const cityZoom = process.env.E2E_CLUSTER_SCENARIO === 'city-zoom';
const scenario = closeUp
  ? { level: 18, initial: 18.8, stable: 18.9, split: 19, reverse: 18.9, merge: 18.7 }
  : cityZoom
    ? { level: 8, initial: 8.8, stable: 9.05, split: 9.3, reverse: 8.95, merge: 8.7 }
    : { level: 14, initial: 14.8, stable: 15.05, split: 15.3, reverse: 14.95, merge: 14.7 };
const cell = 360 / 2 ** (scenario.level + 3);
const west = -180 + Math.floor((69.28 + 180) / cell) * cell;
const south = -90 + Math.floor((41.31 + 90) / cell) * cell;
const center = [west + cell / 2, south + cell / 2];
const locations = (closeUp ? [0.05, 0.95] : [0.25, 0.75]).map((fraction) => ({
  lon: west + fraction * cell,
  lat: closeUp ? south + fraction * cell : center[1],
}));
const radians = (degrees) => (degrees * Math.PI) / 180;
const angularDistance =
  Math.sin(radians(locations[1].lat - locations[0].lat) / 2) ** 2 +
  Math.cos(radians(locations[0].lat)) *
    Math.cos(radians(locations[1].lat)) *
    Math.sin(radians(locations[1].lon - locations[0].lon) / 2) ** 2;
const distanceMetres =
  6371008.8 * 2 * Math.atan2(Math.sqrt(angularDistance), Math.sqrt(1 - angularDistance));
if (closeUp) assert.ok(distanceMetres > 20 && distanceMetres < 30);
const response = await browser.newContext();
const configuration = await response.request.get(
  process.env.E2E_MAP_CONFIG_URL ?? origin + '/api/v1/map/config',
);
assert.ok(configuration.ok());
const config = await configuration.json();
await response.close();
const photo = await readFile(new URL('./fixtures/seoul-synthetic.jpg', import.meta.url));
const covers = Array.from({ length: 2 }, (_, i) => ({
  owner_id: 'map-check',
  asset_id: 'asset-' + i,
  variant_id: 'thumb-' + i,
}));
const records = covers.map((cover, i) => ({
  id: 'memory-' + i,
  title: 'Прогулка ' + (i + 1),
  owner_name: 'Тестовый путешественник',
  owner_id: 'map-check',
  state: 'PUBLISHED',
  version: 1,
  body_markdown: '',
  tag_ids: [],
  collection_ids: [],
  location: { ...locations[i], source: 'MANUAL' },
  media: [
    {
      id: cover.asset_id,
      kind: 'IMAGE',
      state: 'READY',
      variants: [{ id: cover.variant_id, role: 'THUMBNAIL' }],
    },
  ],
}));
let page;
try {
  const sizes = process.env.E2E_WIDTHS
    ? process.env.E2E_WIDTHS.split(',').map(Number)
    : [1440, 390];
  for (const width of sizes) {
    const viewport = { width, height: width > 500 ? 900 : 844 };
    const context = await browser.newContext({
      viewport,
      locale: 'ru-RU',
      isMobile: viewport.width < 500,
      hasTouch: viewport.width < 500,
    });
    await context.addInitScript(
      ({ center, zoom }) =>
        localStorage.setItem(
          'memoryplanet:camera:map-check',
          JSON.stringify({ center, zoom, pitch: 0, bearing: 0 }),
        ),
      { center, zoom: scenario.initial },
    );
    page = await context.newPage();
    page.on('pageerror', (error) => report.errors.push(error.message));
    const requests = [];
    let expanded = 0;
    const mapQueries = [];
    await page.route('**/api/v1/**', async (route) => {
      const url = new URL(route.request().url());
      const path = url.pathname;
      if (path === '/api/v1/map/config') return route.fulfill({ json: config });
      if (path === '/api/v1/auth/session')
        return route.fulfill({
          json: {
            csrf_token: 'test-only',
            user: {
              id: 'map-check',
              display_name: 'Путешественник',
              email: 'map@example.invalid',
              handle: 'mapcheck',
              avatar: 'planet-sage',
              locale: 'ru',
              display_timezone: 'UTC',
              state: 'ACTIVE',
              version: 1,
              map_preferences: { remember_view: true },
            },
          },
        });
      if (path === '/api/v1/map/memories') {
        const zoom = Number(url.searchParams.get('zoom'));
        mapQueries.push({
          at: Date.now(),
          zoom,
          west: Number(url.searchParams.get('west')),
          east: Number(url.searchParams.get('east')),
        });
        const size = 360 / 2 ** (Math.floor(zoom) + 3);
        const groups = new Map();
        for (const [i, location] of locations.entries()) {
          const key =
            Math.floor((location.lon + 180) / size) + ':' + Math.floor((location.lat + 90) / size);
          const members = groups.get(key) ?? [];
          members.push({ ...location, id: 'memory-' + i, preview: covers[i] });
          groups.set(key, members);
        }
        const items = [...groups.values()].map((members) => {
          const bounds = {
            west: Math.min(...members.map((m) => m.lon)),
            east: Math.max(...members.map((m) => m.lon)),
            south: Math.min(...members.map((m) => m.lat)),
            north: Math.max(...members.map((m) => m.lat)),
          };
          return {
            type: members.length > 1 ? 'cluster' : 'pin',
            id: members.length > 1 ? '' : members[0].id,
            title: members.length > 1 ? '' : 'Прогулка',
            lon: members.reduce((sum, m) => sum + m.lon, 0) / members.length,
            lat: members.reduce((sum, m) => sum + m.lat, 0) / members.length,
            count: members.length,
            bounds,
            ...(members.length > 1
              ? { cluster_token: 'cluster-fixture', previews: members.map((m) => m.preview) }
              : { preview: members[0].preview }),
          };
        });
        return route.fulfill({ json: { viewport_id: url.searchParams.get('viewport_id'), items } });
      }
      if (path === '/api/v1/map/clusters/expand') {
        assert.equal(route.request().method(), 'POST');
        assert.equal(route.request().postDataJSON().cluster_token, 'cluster-fixture');
        expanded++;
        return route.fulfill({ json: { items: records } });
      }
      if (path.startsWith('/api/v1/media/')) {
        requests.push(path);
        return route.fulfill({ contentType: 'image/jpeg', body: photo });
      }
      if (path === '/api/v1/memory-filters')
        return route.fulfill({
          json: {
            authors: [],
            categories: [],
            tags: [],
            collections: [],
            next_cursor: '',
          },
        });
      assert.equal(route.request().method(), 'GET', 'Unexpected mutation: ' + path);
      if (path.startsWith('/api/v1/memories/')) {
        const record = records.find((item) => item.id === path.split('/').pop());
        assert.ok(record);
        return route.fulfill({ json: record });
      }
      return route.fulfill({ json: { items: [], next_cursor: '' } });
    });
    await page.goto(origin, { waitUntil: 'domcontentloaded' });
    await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
      timeout: 60000,
    });
    const marker = page.locator('.memory-map-preview');
    await expect(marker).toHaveCount(1);
    await expect(marker).toBeVisible({ timeout: 30000 });
    await expect(marker.locator('.memory-map-count')).toHaveText('2');
    await page.waitForTimeout(400);
    const canvas = page.locator('.maplibregl-canvas');
    const box = await canvas.boundingBox();
    const position = { x: box.x + box.width / 2, y: box.y + box.height / 2 };
    const camera = () =>
      page.evaluate(() => JSON.parse(localStorage.getItem('memoryplanet:camera:map-check')));
    const settle = async () => {
      await page.waitForTimeout(750);
    };
    const pan = async (pixels) => {
      // Pointer drag is the same map interaction on a mouse or a touch device.
      await page.mouse.move(position.x + 60, position.y + 60);
      await page.mouse.down();
      await page.mouse.move(position.x + 60 + pixels, position.y + 60, { steps: 8 });
      await page.waitForTimeout(150);
      await page.mouse.up();
      await settle();
    };
    const queriesBefore = mapQueries.length;
    if (viewport.width < 500 && !closeUp) {
      const session = await context.newCDPSession(page);
      const zoomBeforeTouch = (await camera()).zoom;
      const touch = (distance) => [
        { x: position.x - distance, y: position.y + 100, id: 1 },
        { x: position.x + distance, y: position.y + 100, id: 2 },
      ];
      await session.send('Input.dispatchTouchEvent', {
        type: 'touchStart',
        touchPoints: touch(45),
      });
      for (let i = 1; i <= 10; i++) {
        await session.send('Input.dispatchTouchEvent', {
          type: 'touchMove',
          touchPoints: touch(45 + i * 0.5),
        });
        await page.waitForTimeout(20);
      }
      await session.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] });
      await settle();
      const afterTouch = (await camera()).zoom;
      assert.ok(
        afterTouch > zoomBeforeTouch,
        `A real two-finger pinch must increase zoom (${zoomBeforeTouch} -> ${afterTouch})`,
      );
      assert.ok(afterTouch < scenario.level + 1.2, 'A small pinch stays inside the stable level');
      await expect(marker).toHaveCount(1);
      await session.detach();
    }
    await pan(3);
    assert.ok(
      mapQueries
        .slice(queriesBefore)
        .every(
          (q) => q.zoom === scenario.level && q.at - mapQueries[queriesBefore - 1].at >= 15000,
        ),
      'A tiny pan must reuse a fresh buffered region',
    );
    await expect(marker).toHaveCount(1);
    await page.mouse.move(position.x, position.y);
    // Observe actual rendered elements, including intermediate opacity and
    // positions. The application contains no test-only map access or controls.
    await page.evaluate(() => {
      window.clusterSamples = [];
      window.collectClusterSamples = true;
      const observe = () => {
        if (!window.collectClusterSamples) return;
        const items = [...document.querySelectorAll('.memory-map-preview')]
          .filter((b) => !b.hidden)
          .map((b) => ({
            opacity: Number(getComputedStyle(b).opacity),
            disabled: b.disabled,
            x: b.getBoundingClientRect().x,
            y: b.getBoundingClientRect().y,
            count: b.querySelector('.memory-map-count')?.textContent,
          }));
        window.clusterSamples.push({ time: performance.now(), items });
        requestAnimationFrame(observe);
      };
      requestAnimationFrame(observe);
    });
    const wheelTo = async (target, direction) => {
      for (let i = 0; i < 60; i++) {
        const zoom = (await camera()).zoom;
        if (direction > 0 ? zoom >= target : zoom <= target) return zoom;
        await page.mouse.wheel(0, direction > 0 ? -12 : 12);
        await settle();
      }
      throw new Error(
        'Could not reach target zoom ' + target + ': ' + JSON.stringify(await camera()),
      );
    };
    await wheelTo(scenario.stable, 1);
    const beforeSplit = (await camera()).zoom;
    assert.ok(
      beforeSplit < scenario.level + 1.2,
      'Small zoom step must remain inside the stable band',
    );
    assert.ok(
      mapQueries.every((q) => q.zoom === scenario.level),
      'Fractional zoom must retain its grouping level: ' + JSON.stringify(mapQueries),
    );
    await expect(marker).toHaveCount(1);
    await page.screenshot({ path: directory + '/stable-' + viewport.width + '.png' });
    if (closeUp) {
      if (viewport.width < 500) {
        await page.getByRole('button', { name: 'Настроить карту', exact: true }).click();
      }
      await page.getByRole('button', { name: 'Приблизить карту', exact: true }).click();
      await expect.poll(async () => (await camera()).zoom).toBe(scenario.split);
      await settle();
      if (viewport.width < 500) {
        await page.getByRole('button', { name: 'Настроить карту', exact: true }).click();
      }
      await page.mouse.move(position.x, position.y);
    } else if (cityZoom && width < 500) {
      const session = await context.newCDPSession(page);
      const touch = (radius) => [
        { x: position.x - radius, y: position.y + 100, id: 1 },
        { x: position.x + radius, y: position.y + 100, id: 2 },
      ];
      const before = mapQueries.length;
      await session.send('Input.dispatchTouchEvent', {
        type: 'touchStart',
        touchPoints: touch(45),
      });
      for (let radius = 46; radius <= 62; radius++) {
        await session.send('Input.dispatchTouchEvent', {
          type: 'touchMove',
          touchPoints: touch(radius),
        });
        await page.waitForTimeout(70);
      }
      // The fingers are still down: a stale city cluster must already have split.
      await expect(marker).toHaveCount(2);
      assert.ok(mapQueries.slice(before).some((query) => query.zoom === scenario.level + 1));
      for (const item of await marker.all()) {
        const bounds = await item.boundingBox();
        assert.ok(bounds.x >= 0 && bounds.x + bounds.width <= viewport.width);
        assert.ok(bounds.y >= 0 && bounds.y + bounds.height <= viewport.height);
      }
      await session.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] });
      await settle();
      const destination = await camera();
      assert.ok(Math.abs(destination.center[0] - center[0]) < cell / 2);
      assert.ok(Math.abs(destination.center[1] - center[1]) < cell / 2);
      await session.detach();
      await page.mouse.move(position.x + 10, position.y);
      await page.mouse.move(position.x, position.y);
    } else {
      await wheelTo(scenario.split, 1);
    }
    await expect(marker).toHaveCount(2);
    await page.waitForTimeout(400);
    assert.equal(mapQueries.at(-1).zoom, scenario.level + 1);
    await page.screenshot({ path: directory + '/split-' + viewport.width + '.png' });
    const splitQueries = mapQueries.length;
    await wheelTo(scenario.reverse, -1);
    assert.ok((await camera()).zoom > scenario.level + 0.8);
    await expect(marker).toHaveCount(2);
    assert.ok(
      mapQueries.slice(splitQueries).every((q) => q.zoom === scenario.level + 1),
      'A small reverse gesture must not immediately merge',
    );
    await wheelTo(scenario.merge, -1);
    await expect(marker).toHaveCount(1);
    await expect(marker.locator('.memory-map-count')).toHaveText('2');
    await page.waitForTimeout(400);
    const samples = await page.evaluate(() => {
      window.collectClusterSamples = false;
      return window.clusterSamples;
    });
    const intermediate = samples.filter((s) =>
      s.items.some((b) => b.opacity > 0.03 && b.opacity < 0.97),
    );
    assert.ok(
      intermediate.length >= 2,
      'Split/merge must contain visible intermediate animation frames',
    );
    assert.ok(
      samples.some((s) => s.items.some((b) => b.disabled && b.opacity > 0)),
      'Outgoing cluster must fade without remaining clickable',
    );
    await page.screenshot({ path: directory + '/merged-' + viewport.width + '.png' });
    await marker.click();
    if (closeUp) {
      // The wide pair is framed by its full bounds; a tap must reveal both pins.
      await expect(marker).toHaveCount(2);
      await settle();
      for (const item of await marker.all()) {
        const bounds = await item.boundingBox();
        assert.ok(bounds.x >= 0 && bounds.x + bounds.width <= viewport.width);
        assert.ok(bounds.y >= 0 && bounds.y + bounds.height <= viewport.height);
      }
    } else {
      if (await page.locator('.memory-fan').isVisible()) {
        await page
          .getByRole('button', { name: 'Открыть список воспоминаний', exact: true })
          .click();
      }
      const panel = page.getByRole('region', { name: 'Воспоминания в этом месте', exact: true });
      await expect(panel).toBeVisible();
      await expect(panel.locator('.memory-list-open')).toHaveCount(2);
      // One fan request plus the panel effect (mounted twice by React StrictMode).
      assert.ok(expanded >= 1 && expanded <= 3);
    }
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1));
    report.scenarios.push({
      width: viewport.width,
      passed: true,
      mapQueries,
      intermediateFrames: intermediate.length,
      scenario: closeUp ? 'max-zoom' : cityZoom ? 'city-zoom' : 'city',
      initialZoom: scenario.initial,
      distanceMetres,
      beforeSplit,
      finalZoom: (await camera()).zoom,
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
console.log(JSON.stringify(report));
