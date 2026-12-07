import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';

const origin = process.env.E2E_ORIGIN ?? 'http://127.0.0.1:15173';
const local = ['127.0.0.1', 'localhost'].includes(new URL(origin).hostname);
const publicOrigin = 'http://127.0.0.1:8080';
assert.ok(local || origin === publicOrigin);
const directory = process.env.E2E_REPORT_DIR ?? '/tmp/memoryplanet-search-area';
await mkdir(directory, { recursive: true });
const report = { passed: false, scenarios: [], requests: [], errors: [] };
const browser = await chromium.launch({
  executablePath: process.env.E2E_CHROME ?? '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--enable-unsafe-swiftshader', '--disable-quic'],
});
const context = await browser.newContext({
  viewport: { width: 1440, height: 900 },
  locale: 'ru-RU',
});
await context.addInitScript(() => {
  localStorage.setItem(
    'memoryplanet:camera:visitor',
    JSON.stringify({ center: [69.28, 41.31], zoom: 6.8, pitch: 0, bearing: 0 }),
  );
});
const page = await context.newPage();
page.on('pageerror', (error) => report.errors.push(error.message));
page.on('request', (request) => {
  const url = new URL(request.url());
  if (url.hostname === 'photon.komoot.io') {
    report.requests.push(Object.fromEntries(url.searchParams));
  }
});
if (local) {
  await page.route('**/api/v1/**', async (route) => {
    assert.equal(route.request().method(), 'GET');
    const url = new URL(route.request().url());
    const response = await route.fetch({ url: publicOrigin + url.pathname + url.search });
    await route.fulfill({ response });
  });
}
const input = page.getByLabel('Поиск города, улицы или места', { exact: true });
const results = page.locator('.place-results button');
async function camera() {
  return page.evaluate(() =>
    JSON.parse(localStorage.getItem('memoryplanet:camera:visitor') ?? 'null'),
  );
}
async function search(query) {
  await input.fill(query);
  await input.press('Enter');
  await expect(
    page.getByRole('search').getByRole('button', { name: 'Найти', exact: true }),
  ).toBeEnabled({ timeout: 25000 });
}
async function cafe(query = 'Бон') {
  await search(query);
  await expect(results.first()).toContainText('Кафе', { timeout: 25000 });
  await expect(results.first()).toContainText(/Tashkent|Toshkent|Ташкент|Тошкент/);
  await expect(results.first().locator('strong')).toHaveText(/bon|бон/i);
  await expect(page.getByRole('search').getByRole('status')).toHaveCount(0);
}
async function zoomButton(name, amount) {
  // Close the search overlay before using controls underneath it.
  await input.press('Escape');
  const button = page.getByRole('button', { name, exact: true });
  if (!(await button.isVisible())) {
    await page.getByRole('button', { name: 'Настроить карту', exact: true }).click();
  }
  const before = (await camera()).zoom;
  await button.click();
  await expect
    .poll(async () => Math.abs((await camera()).zoom - before - amount), { timeout: 5000 })
    .toBeLessThan(0.02);
}
try {
  await page.goto(origin, { waitUntil: 'domcontentloaded' });
  await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
    timeout: 60000,
  });
  await cafe();
  assert.ok(
    report.requests.some(
      (request) => request.q === 'Bon' && request.zoom === '7' && request.lon === '69.2800',
    ),
  );
  await page.screenshot({ path: directory + '/01-wide-tashkent.png' });
  report.scenarios.push(
    'Real Photon: Cyrillic Bon finds Tashkent cafes at fractional zoom 6.8 without extra zooming',
  );

  for (let step = 0; step < 3; step++) {
    await zoomButton('Приблизить карту', 1);
  }
  const fractional = (await camera()).zoom;
  assert.ok(Math.abs(fractional - Math.round(fractional)) > 0.1);
  await cafe();
  assert.ok(
    report.requests.some(
      (request) => request.q === 'Bon' && request.zoom === String(Math.round(fractional)),
    ),
  );
  report.scenarios.push(
    'A normal fractional city zoom also returns cafes without HTTP 400 fallbacks',
  );

  const beforeDrag = await camera();
  const box = await page.locator('.maplibregl-canvas').boundingBox();
  assert.ok(box);
  await page.mouse.move(box.x + box.width * 0.6, box.y + box.height * 0.55);
  await page.mouse.down();
  await page.mouse.move(box.x + box.width * 0.6 + 120, box.y + box.height * 0.55 + 40, {
    steps: 12,
  });
  await page.waitForTimeout(250);
  const duringDrag = page.waitForRequest((request) => {
    const url = new URL(request.url());
    return (
      url.hostname === 'photon.komoot.io' &&
      url.searchParams.get('q') === 'Бон' &&
      url.searchParams.get('include') === 'osm.amenity.cafe'
    );
  });
  await input.fill('кафе Бон');
  await input.press('Enter');
  const request = new URL((await duringDrag).url());
  const lon = Number(request.searchParams.get('lon'));
  const lat = Number(request.searchParams.get('lat'));
  assert.ok(
    Math.abs(lon - beforeDrag.center[0]) + Math.abs(lat - beforeDrag.center[1]) > 0.01,
    'Search must see the in-progress pan before mouseup',
  );
  await page.mouse.up();
  await expect(results.first()).toContainText('Кафе', { timeout: 25000 });
  report.scenarios.push('Search during an unfinished drag uses the current visible map position');

  await search('Nairobi');
  await expect(results.first().locator('strong')).toHaveText(/Nairobi|Найроби/, { timeout: 25000 });
  await expect(results.first()).toContainText('Город');
  report.scenarios.push('An exact distant city remains discoverable from the Tashkent view');

  await page.setViewportSize({ width: 390, height: 844 });
  for (let step = 0; step < 3; step++) {
    await zoomButton('Отдалить карту', -1);
  }
  const toggle = page.getByRole('button', { name: 'Настроить карту', exact: true });
  if ((await toggle.getAttribute('aria-expanded')) === 'true') {
    await toggle.click();
  }
  await cafe();
  const dropdown = await page.locator('.place-results').boundingBox();
  assert.ok(dropdown && dropdown.x >= 0 && dropdown.x + dropdown.width <= 391);
  await page.screenshot({ path: directory + '/02-wide-tashkent-mobile.png' });
  report.scenarios.push(
    'Mobile city overview at the same fractional zoom retains local results and fits the viewport',
  );
  assert.ok(report.requests.every((request) => !request.zoom || /^\d+$/.test(request.zoom)));
  assert.deepEqual(report.errors, []);
  report.passed = true;
} finally {
  await page.mouse.up().catch(() => {});
  await writeFile(directory + '/area.json', JSON.stringify(report, null, 2));
  await browser.close();
}
console.log(
  JSON.stringify({ passed: report.passed, scenarios: report.scenarios, errors: report.errors }),
);
