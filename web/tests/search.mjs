import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';

const origin = process.env.E2E_ORIGIN ?? 'http://127.0.0.1:15173';
const local = ['localhost', '127.0.0.1'].includes(new URL(origin).hostname);
const publicOrigin = 'http://127.0.0.1:8080';
if (!local && origin !== publicOrigin) {
  throw new Error('Search verification supports only localhost or Memory Planet public UI');
}
const directory = process.env.E2E_REPORT_DIR ?? '/tmp/memoryplanet-search-browser';
await mkdir(directory, { recursive: true });
const report = { passed: false, scenarios: [], errors: [], requests: [], network: [] };
const placeResponses = new Map();
const browser = await chromium.launch({
  executablePath: process.env.E2E_CHROME ?? '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--enable-unsafe-swiftshader', '--disable-quic'],
});
const context = await browser.newContext({
  viewport: { width: 1440, height: 900 },
  locale: 'ru-RU',
});
// Only a browser camera preference is written. The test is anonymous and never
// creates accounts, memories, files or other persistent application data.
await context.addInitScript(() => {
  localStorage.setItem(
    'memoryplanet:camera:visitor',
    JSON.stringify({
      center: [69.28, 41.31],
      zoom: 12,
      pitch: 0,
      bearing: 0,
    }),
  );
});
const page = await context.newPage();
page.on('pageerror', (error) => report.errors.push(error.message));
page.on('request', (request) => {
  const url = new URL(request.url());
  if (url.hostname === 'photon.komoot.io') {
    report.requests.push(
      Object.fromEntries(
        [...new Set(url.searchParams.keys())].map((key) => {
          const values = url.searchParams.getAll(key);
          return [key, values.length === 1 ? values[0] : values];
        }),
      ),
    );
  }
});
page.on('requestfailed', (request) => {
  if (new URL(request.url()).hostname === 'photon.komoot.io') {
    report.network.push({ url: request.url(), error: request.failure()?.errorText });
  }
});
page.on('response', (response) => {
  const url = new URL(response.url());
  const cityCatalog = url.pathname === '/api/v1/map/cities';
  if (url.hostname === 'photon.komoot.io') {
    report.network.push({ url: url.href, status: response.status() });
  }
  if ((!cityCatalog && url.hostname !== 'photon.komoot.io') || !response.ok()) {
    return;
  }
  void response
    .json()
    .then((body) => {
      const query = url.searchParams.get('q');
      const features = cityCatalog
        ? (body.items ?? []).map((city) => ({
            properties: { name: city.name, type: 'city' },
            geometry: { coordinates: [city.lon, city.lat] },
          }))
        : (body.features ?? []);
      placeResponses.set(query, [
        ...(placeResponses.get(query) ?? []),
        ...features.map((feature) => ({
          ...feature,
          provider: cityCatalog ? 'GEONAMES' : 'PHOTON',
        })),
      ]);
    })
    .catch(() => {
      /* An aborted response can have no readable body. */
    });
});
if (local) {
  // Exercise the exact built frontend with real, read-only public API responses.
  await page.route('**/api/v1/**', async (route) => {
    assert.equal(route.request().method(), 'GET');
    const request = new URL(route.request().url());
    const response = await route.fetch({ url: publicOrigin + request.pathname + request.search });
    if (request.pathname === '/api/v1/map/config') {
      // Preview the new Discovery policy before the two-service rollout.
      // Public verification below uses the actual server response unchanged.
      const config = await response.json();
      config.search.on_submit_only = false;
      await route.fulfill({ response, json: config });
      return;
    }
    await route.fulfill({ response });
  });
}
const input = page.getByLabel('Поиск города, улицы или места', { exact: true });
const results = page.locator('.place-results button');
async function ready() {
  await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
    timeout: 60000,
  });
}
async function search(query) {
  await input.fill(query);
  await input.press('Enter');
  await expect(
    page.getByRole('search').getByRole('button', { name: 'Найти', exact: true }),
  ).toBeEnabled({ timeout: 25000 });
}
async function selectFirst(query, zoom) {
  const name = await results.first().locator('strong').textContent();
  const detail = await results.first().locator('small').textContent();
  const variants = Array.isArray(query) ? query : [query];
  const provider = detail.includes('GeoNames') ? 'GEONAMES' : 'PHOTON';
  const candidates = variants
    .flatMap((variant) => placeResponses.get(variant) ?? [])
    .filter((feature) => feature.provider === provider)
    .filter(
      (feature) =>
        feature.properties?.name === name &&
        (!detail.includes('Город') || feature.properties.type === 'city'),
    );
  const expected =
    candidates.find(
      (feature) => feature.properties.street && detail.includes(feature.properties.street),
    ) ?? candidates[0];
  assert.ok(expected, 'The selected place must come from an actual provider response');
  await results.first().click();
  await expect(page.locator('.place-results')).toHaveCount(0);
  await expect
    .poll(async () =>
      page.evaluate(
        ([coordinates, zoom]) => {
          const value = JSON.parse(localStorage.getItem('memoryplanet:camera:visitor') ?? 'null');
          return (
            !!value &&
            Math.abs(value.center[0] - coordinates[0]) < 0.00001 &&
            Math.abs(value.center[1] - coordinates[1]) < 0.00001 &&
            Math.abs(value.zoom - zoom) < 0.01
          );
        },
        [expected.geometry.coordinates, zoom],
      ),
    )
    .toBe(true);
}
async function fits() {
  const box = await page.locator('.place-results').boundingBox();
  const viewport = page.viewportSize();
  assert.ok(box && box.x >= 0 && box.x + box.width <= viewport.width + 1);
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1));
}
try {
  await page.goto(origin, { waitUntil: 'domcontentloaded' });
  await ready();
  const config = await page.evaluate(async () => {
    const response = await fetch('/api/v1/map/config');
    return response.json();
  });
  assert.equal(
    config.search.on_submit_only,
    false,
    'Discovery must advertise automatic suggestions',
  );
  const count = report.requests.length;
  await input.fill('Bon');
  await page.waitForTimeout(200);
  assert.equal(
    report.requests.length,
    count,
    'Typing within the debounce interval must not query the public Photon service',
  );
  await input.press('Enter');
  await expect(results.first()).toContainText('Кафе', { timeout: 20000 });
  await expect(results.first().locator('strong')).toHaveText(/bon/i);
  await expect(results.first()).toContainText(/Tashkent|Ташкент/);
  assert.ok(
    report.requests.some(
      (request) => request.q === 'Bon' && request.lon === '69.2800' && request.lat === '41.3100',
    ),
  );
  await fits();
  await page.screenshot({ path: directory + '/01-cafe-desktop.png' });
  await selectFirst('Bon', 16);
  report.scenarios.push(
    'Real Photon: nearby Bon cafe with type, street and correct map destination; immediate manual submit before the debounce timer',
  );

  await search('Tashkent City Park');
  await expect(results.first().locator('strong')).toHaveText('Tashkent City Park', {
    timeout: 20000,
  });
  await expect(results.first()).toContainText('Парк');
  await selectFirst('Tashkent City Park', 16);
  report.scenarios.push('Real Photon: Tashkent City Park found as a park');

  await search('Nairobi');
  await expect(results.first().locator('strong')).toHaveText('Nairobi', { timeout: 20000 });
  await expect(results.first()).toContainText('Город');
  await selectFirst('Nairobi', 11);
  report.scenarios.push(
    'Real Photon: distant Nairobi remains discoverable from a city-scale Tashkent view',
  );

  await page.setViewportSize({ width: 390, height: 844 });
  await page.reload({ waitUntil: 'domcontentloaded' });
  await ready();
  await search('Tashkent City Park');
  await expect(results.first()).toContainText('Парк', { timeout: 20000 });
  await fits();
  await page.screenshot({ path: directory + '/02-park-mobile.png' });
  report.scenarios.push('Mobile 390px: full addresses wrap inside the search dropdown');

  await page.setViewportSize({ width: 844, height: 390 });
  await fits();
  await page.screenshot({ path: directory + '/03-park-landscape.png' });
  report.scenarios.push('Mobile landscape 844x390: search dropdown remains inside the viewport');

  await page.setViewportSize({ width: 1440, height: 900 });
  await page.reload({ waitUntil: 'domcontentloaded' });
  await ready();
  const beforeRussian = report.requests.length;
  await input.fill('Б');
  await page.waitForTimeout(650);
  await input.fill('Бо');
  await page.waitForTimeout(650);
  assert.equal(
    report.requests.length,
    beforeRussian,
    'One or two characters must not query Photon',
  );
  await input.pressSequentially('н');
  await expect(results.first().locator('strong')).toHaveText(/bon/i, { timeout: 25000 });
  await expect(results.first()).toContainText('Кафе');
  await expect(results.first()).toContainText(/Tashkent|Ташкент/);
  await expect(input).toHaveValue('Бон');
  const russianRequests = report.requests.slice(beforeRussian);
  assert.ok(russianRequests.some((request) => request.q === 'Бон'));
  assert.ok(russianRequests.some((request) => request.q === 'Bon'));
  assert.ok(russianRequests.length <= 3);
  await page.screenshot({ path: directory + '/04-cyrillic-cafe.png' });
  const beforeCached = report.requests.length;
  await search('Бон');
  await expect(results.first().locator('strong')).toHaveText(/bon/i);
  assert.equal(report.requests.length, beforeCached, 'Repeat lookup must use the Photon cache');
  await selectFirst(['Бон', 'Bon'], 16);
  report.scenarios.push(
    'Automatic Cyrillic suggestions after three characters find the cafe without Enter; original input and cached repeats are preserved',
  );

  const beforeTypedCafe = report.requests.length;
  await search('кафе Бон');
  await expect(results.first().locator('strong')).toHaveText(/bon/i, { timeout: 20000 });
  await expect(results.first()).toContainText('Кафе');
  assert.ok(
    report.requests
      .slice(beforeTypedCafe)
      .some((request) => request.q === 'Bon' && request.include === 'osm.amenity.cafe'),
  );
  await search('кафе');
  await expect(results.first()).toContainText('Кафе', { timeout: 20000 });
  await expect(results.first()).toContainText(/Tashkent|Ташкент/);
  report.scenarios.push(
    'Russian cafe type filters the brand correctly; a bare cafe category finds nearby cafes',
  );

  await search('парк Ташкент');
  await expect(results.first().locator('strong')).toHaveText('Tashkent City Park', {
    timeout: 20000,
  });
  await expect(results.first()).toContainText('Парк');
  await selectFirst(['Ташкент', 'Tashkent'], 16);
  await search('Найроби');
  await expect(results.first().locator('strong')).toHaveText(/Найроби|Nairobi/, { timeout: 20000 });
  await expect(results.first()).toContainText('Город');
  await selectFirst(['Найроби', 'Nayrobi'], 11);
  report.scenarios.push(
    'Russian park search and a distant city remain correct, with exact selected coordinates',
  );

  const photon = 'https://photon.komoot.io/api/**';
  await page.route(photon, (route) => route.abort('failed'));
  await search('Seoul');
  await expect(results.first()).toContainText('Город', { timeout: 15000 });
  await expect(page.getByRole('status')).toContainText('Часть поиска недоступна');
  report.scenarios.push(
    'Network failure: local city catalog remains usable with an explicit partial-results notice',
  );
  await page.unroute(photon);

  await page.route(/\/api\/v1\/map\/cities\?/, (route) => route.fulfill({ json: { items: [] } }));
  await page.route(photon, async (route) => {
    const query = new URL(route.request().url()).searchParams.get('q');
    if (query === 'Старый запрос') {
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
    await route.fulfill({
      json: {
        features: [
          {
            geometry: { type: 'Point', coordinates: [69.28, 41.31] },
            properties: {
              name: query,
              osm_type: 'N',
              osm_id: query === 'Старый запрос' ? 1 : 2,
              osm_key: 'amenity',
              osm_value: 'cafe',
            },
          },
        ],
      },
    });
  });
  const oldRequest = page.waitForRequest((request) => {
    const url = new URL(request.url());
    return url.hostname === 'photon.komoot.io' && url.searchParams.get('q') === 'Старый запрос';
  });
  await input.fill('Старый запрос');
  await oldRequest;
  await input.fill('Новый запрос');
  await expect(results.first().locator('strong')).toHaveText('Новый запрос', { timeout: 10000 });
  await page.waitForTimeout(1400);
  await expect(results.first().locator('strong')).toHaveText('Новый запрос');
  report.scenarios.push(
    'Automatic cancellation: delayed results from a previous query never replace the current query',
  );
  await input.press('Escape');
  await expect(page.locator('.place-results')).toHaveCount(0);
  const beforeComposition = report.requests.length;
  await input.dispatchEvent('compositionstart');
  await input.fill('東京駅');
  await page.waitForTimeout(700);
  assert.equal(
    report.requests.length,
    beforeComposition,
    'IME must not search unfinished composition',
  );
  await input.dispatchEvent('compositionend');
  await expect(results.first().locator('strong')).toHaveText('東京駅');
  await page.getByLabel('Очистить поиск', { exact: true }).click();
  await expect(input).toHaveValue('');
  await expect(page.locator('.place-results')).toHaveCount(0);
  const afterClear = report.requests.length;
  await page.waitForTimeout(700);
  assert.equal(report.requests.length, afterClear, 'Clearing must cancel scheduled suggestions');
  report.scenarios.push(
    'IME waits for confirmation; Escape and clear close suggestions without reopening',
  );
  assert.deepEqual(report.errors, []);
  report.passed = true;
} finally {
  await writeFile(directory + '/search.json', JSON.stringify(report, null, 2));
  await browser.close();
}
console.log(
  JSON.stringify({ passed: report.passed, scenarios: report.scenarios, errors: report.errors }),
);
