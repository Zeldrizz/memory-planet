// Deterministic UI fixtures; the real map renderer and image loading run in Chrome.
// All application responses are intercepted. No account or server data is changed.
import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';

const origin = process.env.E2E_ORIGIN ?? 'http://127.0.0.1:15174';
assert.ok(['127.0.0.1', 'localhost'].includes(new URL(origin).hostname));
const directory = process.env.E2E_REPORT_DIR ?? '/tmp/memoryplanet-cluster-previews';
await mkdir(directory, { recursive: true });
const browser = await chromium.launch({
  executablePath: process.env.E2E_CHROME ?? '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--enable-unsafe-swiftshader', '--disable-quic'],
});
const report = { passed: false, scenarios: [], errors: [] };
const response = await browser.newContext();
const configuration = await response.request.get('http://127.0.0.1:8080/api/v1/map/config');
assert.ok(configuration.ok());
const config = await configuration.json();
await response.close();
const photo = await readFile(new URL('./fixtures/seoul-synthetic.jpg', import.meta.url));
const covers = Array.from({ length: 10 }, (_, i) => ({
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
  location: { lon: 69.28, lat: 41.31, source: 'MANUAL' },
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
  for (const viewport of [
    { width: 1440, height: 900 },
    { width: 390, height: 844 },
  ]) {
    const context = await browser.newContext({ viewport, locale: 'ru-RU' });
    await context.addInitScript(() =>
      localStorage.setItem(
        'memoryplanet:camera:map-check',
        JSON.stringify({ center: [69.28, 41.31], zoom: 14, pitch: 0, bearing: 0 }),
      ),
    );
    page = await context.newPage();
    page.on('pageerror', (error) => report.errors.push(error.message));
    const requests = [];
    let expanded = 0;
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
      if (path === '/api/v1/map/memories')
        return route.fulfill({
          json: {
            viewport_id: url.searchParams.get('viewport_id'),
            items: [
              {
                type: 'cluster',
                id: '',
                title: '',
                lon: 69.28,
                lat: 41.31,
                count: covers.length,
                bounds: { west: 69.28, south: 41.31, east: 69.28, north: 41.31 },
                cluster_token: 'cluster-fixture',
                previews: covers,
              },
            ],
          },
        });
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
    await expect(marker).toBeVisible({ timeout: 30000 });
    await expect(marker.locator('.memory-map-count')).toHaveText(String(covers.length));
    const changes = await marker.evaluate(async (button, count) => {
      const seen = new Set();
      const gaps = [];
      let previous, changedAt;
      let smooth = false;
      let duration = 0;
      const deadline = performance.now() + (count + 2) * 2000;
      while (performance.now() < deadline && seen.size < count) {
        const image = button.querySelector('img.is-current');
        if (image) {
          if (image.src !== previous) {
            const now = performance.now();
            if (changedAt !== undefined) gaps.push(now - changedAt);
            previous = image.src;
            changedAt = now;
            seen.add(image.src);
          }
          const style = getComputedStyle(image);
          const outgoing = button.querySelector('img.is-previous');
          const opacity = Number(style.opacity);
          if (
            outgoing &&
            opacity > 0 &&
            opacity < 1 &&
            Number(getComputedStyle(outgoing).opacity) === 1
          ) {
            smooth = true;
            duration = parseFloat(style.animationDuration);
          }
        }
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
      return { count: seen.size, gaps, smooth, duration };
    }, covers.length);
    assert.equal(changes.count, covers.length, 'Every available cover should rotate');
    assert.ok(
      changes.gaps.slice(1).every((gap) => gap >= 1700),
      'Covers should remain for about two seconds',
    );
    assert.ok(changes.smooth, 'The next cover must fade over an opaque previous cover');
    assert.equal(changes.duration, 0.65, 'The fade should last 650 milliseconds');
    assert.equal(requests.length, covers.length, 'Cycling should reuse loaded images');
    await page.waitForTimeout(700);
    await page.emulateMedia({ reducedMotion: 'reduce' });
    const paused = await marker.locator('img.is-current').getAttribute('src');
    await page.waitForTimeout(2200);
    assert.equal(await marker.locator('img.is-current').getAttribute('src'), paused);
    assert.equal(
      await marker
        .locator('img.is-current')
        .evaluate((image) => getComputedStyle(image).animationName),
      'none',
    );
    await page.emulateMedia({ reducedMotion: 'no-preference' });
    const zoomBefore = await page.evaluate(
      () => JSON.parse(localStorage.getItem('memoryplanet:camera:map-check')).zoom,
    );
    await page.screenshot({ path: directory + '/cluster-' + viewport.width + '.png' });
    await marker.click();
    await expect(page.locator('.memory-fan-leaf')).toHaveCount(covers.length);
    await page.getByRole('button', { name: 'Открыть список воспоминаний', exact: true }).click();
    const panel = page.getByRole('region', { name: 'Воспоминания в этом месте', exact: true });
    await expect(panel).toBeVisible();
    await expect(panel.locator('.memory-list-open')).toHaveCount(covers.length);
    await expect(panel.locator('.memory-list-icon img')).toHaveCount(covers.length);
    assert.equal(expanded, 2);
    const zoomAfter = await page.evaluate(
      () => JSON.parse(localStorage.getItem('memoryplanet:camera:map-check')).zoom,
    );
    assert.equal(
      zoomAfter,
      zoomBefore,
      'Opening identical-coordinate memories must not require zoom',
    );
    await page.screenshot({ path: directory + '/cluster-list-' + viewport.width + '.png' });
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1));
    await panel.locator('.memory-list-open').first().click();
    await expect(page.locator('.memory-panel h2').first()).toContainText('Прогулка 1');
    report.scenarios.push(
      viewport.width +
        'px: all ten covers rotate every two seconds with a 650ms fade; reduced motion, count badge and opening memories work',
    );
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
